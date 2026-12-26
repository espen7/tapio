/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.espen7.tapio.actor;

import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.pattern.RetrySupport;
import io.github.espen7.tapio.util.WildcardIndex;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证同步至 Pekko {@code 2119e6719a} 的 {@code tapio-actor} 关键行为修复。
 */
class Baseline2119AlignmentTest {

    @Test
    void receiveTimeoutImplementsNoSerializationVerificationNeeded() {
        ReceiveTimeout timeout = new ReceiveTimeout(Duration.ofSeconds(1));
        assertInstanceOf(NoSerializationVerificationNeeded.class, timeout);
    }

    @Test
    void subMillisecondPositiveRestartWindowIsAtLeastOneMillis() {
        SupervisorStrategy.Directive directive = SupervisorStrategy.Directive.Resume;
        Integer millis = new ExposedStrategy(directive).exposedWindowMillis(Duration.ofNanos(500_000));
        assertEquals(1, millis);
        assertEquals(0, new ExposedStrategy(directive).exposedWindowMillis(Duration.ZERO));
    }

    @Test
    void retrySupportFailsWhenAttemptReturnsNull() {
        ActorSystem system = ActorSystem.create("retry-null-test");
        try {
            CompletableFuture<String> future = RetrySupport.<String>retry(
                    () -> null,
                    1,
                    system.dispatcher()).toCompletableFuture();
            Throwable cause = assertThrows(Exception.class, () -> future.get(3, TimeUnit.SECONDS)).getCause();
            assertInstanceOf(NullPointerException.class, cause);
        } finally {
            system.terminate().toCompletableFuture().join();
        }
    }

    @Test
    void wildcardIndexHandlesSuffixEmptyInsertAndBacktracking() {
        WildcardIndex<String> index = new WildcardIndex<String>()
                .insert(new String[]{"a", "bc*", "x"}, "long")
                .insert(new String[]{"a", "b*", "y"}, "short")
                .insert(new String[]{"a", "d*", "**"}, "suffix-double");
        assertEquals(Optional.of("long"), index.find(List.of("a", "bc1", "x")));
        assertEquals(Optional.of("short"), index.find(List.of("a", "bc1", "y")));
        assertEquals(Optional.of("suffix-double"), index.find(List.of("a", "d1", "z", "w")));

        WildcardIndex<String> suffixOnly = new WildcardIndex<String>()
                .insert(new String[]{"a", "b*", "**"}, "matched");
        assertEquals(Optional.of("matched"), suffixOnly.find(List.of("a", "b1", "z")));
    }

    @Test
    void childFailureEnvelopeIsClearedAfterHandling() throws Exception {
        ActorSystem system = ActorSystem.create("failure-envelope-test");
        try {
            CompletableFuture<ActorRef> hookSender = new CompletableFuture<>();
            CountDownLatch hookCalled = new CountDownLatch(1);
            ActorRef parent = system.actorOf(Props.create(ParentClearingActor.class,
                    () -> new ParentClearingActor(hookSender, hookCalled)), "parent");
            parent.tell("trigger", ActorRef.noSender);
            assertTrue(hookCalled.await(5, TimeUnit.SECONDS));
            ActorRef observedSender = hookSender.get(3, TimeUnit.SECONDS);
            assertNotEquals("child", observedSender.path().name());
        } finally {
            system.terminate().toCompletableFuture().join();
        }
    }

    @Test
    void preStartFailureCancelsTimersAndAllowsInterruptedRetry() throws Exception {
        ActorSystem system = ActorSystem.create("create-failure-timers-test");
        try {
            CountDownLatch timerFired = new CountDownLatch(1);
            CountDownLatch secondStart = new CountDownLatch(1);
            AtomicInteger starts = new AtomicInteger();
            ActorRef parent = system.actorOf(Props.create(RetryCreateParent.class,
                    () -> new RetryCreateParent(starts, timerFired, secondStart)), "parent");
            parent.tell("spawn", ActorRef.noSender);
            assertTrue(secondStart.await(5, TimeUnit.SECONDS));
            assertEquals(2, starts.get());
            assertTrue(!timerFired.await(200, TimeUnit.MILLISECONDS));
        } finally {
            system.terminate().toCompletableFuture().join();
        }
    }

    @Test
    void fatalRestartMarkerIsClearedAfterSuccessfulRestart() throws Exception {
        ActorSystem system = ActorSystem.create("fatal-marker-clear-test");
        try {
            AtomicInteger creations = new AtomicInteger();
            AtomicInteger preRestarts = new AtomicInteger();
            CountDownLatch ready = new CountDownLatch(1);
            CountDownLatch preRestartDone = new CountDownLatch(1);
            ActorRef parent = system.actorOf(Props.create(FatalRecoveryParent.class,
                    () -> new FatalRecoveryParent(creations, preRestarts, ready, preRestartDone)), "parent");
            parent.tell("start", ActorRef.noSender);
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            parent.tell("fail-child-first", ActorRef.noSender);
            assertTrue(preRestartDone.await(5, TimeUnit.SECONDS));
            assertTrue(preRestarts.get() >= 2);
        } finally {
            system.terminate().toCompletableFuture().join();
        }
    }

    @Test
    void competingAskReplyKeepsRecipientAddressInDeadLetter() throws Exception {
        ActorSystem system = ActorSystem.create("ask-deadletter-test");
        try {
            CountDownLatch deadLetterSeen = new CountDownLatch(1);
            AtomicReference<DeadLetter> captured = new AtomicReference<>();
            ActorRef listener = system.actorOf(Props.create(DeadLetterCapture.class,
                    () -> new DeadLetterCapture(captured, deadLetterSeen)), "dl");
            system.eventStream().subscribe(listener, DeadLetter.class);

            ActorRef target = system.actorOf(Props.create(DoubleReplyActor.class), "double");
            Object answer = Patterns.ask(target, "go", Duration.ofSeconds(3))
                    .toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals("first", answer);
            assertTrue(deadLetterSeen.await(5, TimeUnit.SECONDS));
            assertTrue(captured.get().recipient().path().toString().contains("/temp/"));
            assertEquals("second", captured.get().message());
        } finally {
            system.terminate().toCompletableFuture().join();
        }
    }

    private static final class ExposedStrategy extends OneForOneStrategy {
        private ExposedStrategy(Directive directive) {
            super(1, Duration.ofSeconds(1), t -> directive, false);
        }

        private Integer exposedWindowMillis(Duration window) {
            return windowMillis(window);
        }
    }

    private static final class ParentClearingActor extends AbstractActor {
        private final CompletableFuture<ActorRef> postStopSender;
        private final CountDownLatch childStopped;
        private ActorRef child;

        private ParentClearingActor(CompletableFuture<ActorRef> postStopSender, CountDownLatch childStopped) {
            this.postStopSender = postStopSender;
            this.childStopped = childStopped;
        }

        @Override
        public SupervisorStrategy supervisorStrategy() {
            return new OneForOneStrategy(1, Duration.ofSeconds(10),
                    e -> e instanceof IllegalStateException
                            ? SupervisorStrategy.Directive.Stop
                            : SupervisorStrategy.Directive.Escalate,
                    false) {
                @Override
                public void handleChildTerminated(
                        io.github.espen7.tapio.actor.ActorContext context,
                        ActorRef child,
                        java.util.Collection<ActorRef> children) {
                    postStopSender.complete(getSender());
                    childStopped.countDown();
                }
            };
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchEquals("trigger", m -> {
                        child = getContext().actorOf(Props.create(FailingChild.class), "child");
                        child.tell("boom", getSelf());
                    })
                    .build();
        }
    }

    private static final class FailingChild extends AbstractActor {
        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchEquals("boom", m -> {
                        throw new IllegalStateException("child boom");
                    })
                    .build();
        }
    }

    private static final class RetryCreateParent extends AbstractActor {
        private final AtomicInteger starts;
        private final CountDownLatch timerFired;
        private final CountDownLatch secondStart;

        private RetryCreateParent(AtomicInteger starts, CountDownLatch timerFired, CountDownLatch secondStart) {
            this.starts = starts;
            this.timerFired = timerFired;
            this.secondStart = secondStart;
        }

        @Override
        public SupervisorStrategy supervisorStrategy() {
            return new OneForOneStrategy(3, Duration.ofSeconds(10),
                    e -> e instanceof ActorInitializationException
                            ? SupervisorStrategy.Directive.Restart
                            : SupervisorStrategy.Directive.Escalate,
                    false);
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchEquals("spawn", m -> getContext().actorOf(Props.create(
                            TimerFailingPreStartActor.class,
                            () -> new TimerFailingPreStartActor(starts, timerFired, secondStart)), "timerChild"))
                    .build();
        }
    }

    private static final class TimerFailingPreStartActor extends AbstractActorWithTimers {
        private final AtomicInteger starts;
        private final CountDownLatch timerFired;
        private final CountDownLatch secondStart;

        private TimerFailingPreStartActor(AtomicInteger starts, CountDownLatch timerFired, CountDownLatch secondStart) {
            this.starts = starts;
            this.timerFired = timerFired;
            this.secondStart = secondStart;
        }

        @Override
        public void preStart() throws Exception {
            int n = starts.incrementAndGet();
            if (n == 1) {
                getTimers().startSingleTimer("k", "tick", Duration.ofMillis(50));
                throw new InterruptedException("interrupted start");
            }
            secondStart.countDown();
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchEquals("tick", m -> timerFired.countDown())
                    .build();
        }
    }

    private static final class FatalRecoveryParent extends AbstractActor {
        private final AtomicInteger creations;
        private final AtomicInteger preRestarts;
        private final CountDownLatch ready;
        private final CountDownLatch preRestartDone;
        private ActorRef child;

        private FatalRecoveryParent(AtomicInteger creations, AtomicInteger preRestarts,
                                    CountDownLatch ready, CountDownLatch preRestartDone) {
            this.creations = creations;
            this.preRestarts = preRestarts;
            this.ready = ready;
            this.preRestartDone = preRestartDone;
        }

        @Override
        public SupervisorStrategy supervisorStrategy() {
            return new OneForOneStrategy(10, Duration.ofSeconds(10),
                    e -> SupervisorStrategy.Directive.Restart,
                    false);
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchEquals("start", m -> {
                        child = getContext().actorOf(Props.create(
                                FatalThenRecoverActor.class,
                                () -> new FatalThenRecoverActor(creations, preRestarts, ready, preRestartDone)),
                                "recover");
                        child.tell("fail1", getSelf());
                    })
                    .matchEquals("fail-child-first", m -> child.tell("fail2", getSelf()))
                    .build();
        }
    }

    private static final class FatalThenRecoverActor extends AbstractActor {
        private final AtomicInteger creations;
        private final AtomicInteger preRestarts;
        private final CountDownLatch ready;
        private final CountDownLatch preRestartDone;

        private FatalThenRecoverActor(AtomicInteger creations, AtomicInteger preRestarts,
                                      CountDownLatch ready, CountDownLatch preRestartDone) {
            int c = creations.incrementAndGet();
            this.creations = creations;
            this.preRestarts = preRestarts;
            this.ready = ready;
            this.preRestartDone = preRestartDone;
            if (c == 2) {
                throw new IllegalStateException("replacement boom");
            }
            if (c == 3) {
                ready.countDown();
            }
        }

        @Override
        public void preRestart(Throwable reason, Optional<Object> message) {
            int count = preRestarts.incrementAndGet();
            if (count >= 2) {
                preRestartDone.countDown();
            }
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchEquals("fail1", m -> {
                        throw new IllegalStateException("initial boom");
                    })
                    .matchEquals("fail2", m -> {
                        throw new IllegalStateException("after recovery boom");
                    })
                    .build();
        }
    }

    private static final class DoubleReplyActor extends AbstractActor {
        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchEquals("go", m -> {
                        getSender().tell("first", getSelf());
                        getSender().tell("second", getSelf());
                    })
                    .build();
        }
    }

    private static final class DeadLetterCapture extends AbstractActor {
        private final AtomicReference<DeadLetter> captured;
        private final CountDownLatch seen;

        private DeadLetterCapture(AtomicReference<DeadLetter> captured, CountDownLatch seen) {
            this.captured = captured;
            this.seen = seen;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(DeadLetter.class, dl -> {
                        if ("second".equals(dl.message())) {
                            captured.set(dl);
                            seen.countDown();
                        }
                    })
                    .build();
        }
    }

    private static final class LatchActor extends AbstractActor {
        private final CountDownLatch delivered;

        private LatchActor(CountDownLatch delivered) {
            this.delivered = delivered;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchEquals("ping", m -> delivered.countDown())
                    .build();
        }
    }
}
