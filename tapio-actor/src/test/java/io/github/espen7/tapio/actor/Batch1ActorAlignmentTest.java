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
import io.github.espen7.tapio.dispatch.Dispatchers;
import io.github.espen7.tapio.dispatch.UnboundedControlAwareMailbox;
import io.github.espen7.tapio.event.EventStream;
import io.github.espen7.tapio.event.Warning;
import io.github.espen7.tapio.pattern.CircuitBreaker;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.pattern.RetrySupport;
import io.github.espen7.tapio.serialization.JavaSerializer;
import io.github.espen7.tapio.serialization.Serialization;
import io.github.espen7.tapio.serialization.SerializationExtension;
import io.github.espen7.tapio.util.WildcardIndex;
import org.junit.jupiter.api.Test;

import java.net.MalformedURLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 覆盖 {@code tapio-actor} 偏差修复的定向回归测试。
 */
class Batch1ActorAlignmentTest {

    @Test
    void rootActorPathElementsAndTrailingSlashParsing() throws MalformedURLException {
        RootActorPath root = new RootActorPath(new Address("tapio", "sys"));
        assertEquals(List.of(""), root.elements());
        ActorPath parsed = ActorPath.fromString("tapio://sys/user/a/");
        assertEquals(List.of("user", "a"), parsed.elements());
    }

    @Test
    void addressScopeAndHostCharacterChecks() {
        Address local = new Address("tapio", "sys");
        assertTrue(local.hasLocalScope());
        assertFalse(local.hasGlobalScope());
        assertFalse(local.hasInvalidHostCharacters());
        local.checkHostCharacters();

        Address global = new Address("tapio", "sys", "127.0.0.1", 25520);
        assertFalse(global.hasLocalScope());
        assertTrue(global.hasGlobalScope());
        assertFalse(global.hasInvalidHostCharacters());

        Address bad = new Address("tapio", "sys", "bad_host", 25520);
        assertTrue(bad.hasInvalidHostCharacters());
        assertThrows(IllegalArgumentException.class, bad::checkHostCharacters);
    }

    @Test
    void wildcardIndexFallsBackToDoubleWildcardWhenSingleWildcardNodeHasNoData() {
        WildcardIndex<String> index = new WildcardIndex<String>()
                .insert(new String[]{"user", "a", "b"}, "exact")
                .insert(new String[]{"user", "**"}, "fallback");
        assertEquals(Optional.of("fallback"), index.find(List.of("user", "a")));
        assertEquals(Optional.of("exact"), index.find(List.of("user", "a", "b")));
    }

    @Test
    void escalateDirectiveLogLevelThrowsIllegalState() {
        assertThrows(IllegalStateException.class, SupervisorStrategy.Directive.Escalate::logLevel);
    }

    @Test
    void actorSelectionEmptyRelativeAnchorsAtRootAndResolveOneFailsWithActorNotFound() {
        ActorSystem system = ActorSystem.create("batch1-selection");
        try {
            ActorSelection emptySel = system.actorSelection("");
            assertEquals(((ExtendedActorSystem) system).provider().rootGuardian(), emptySel.anchor());
            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> system.actorSelection("/user/missing").resolveOne(Duration.ofMillis(200))
                            .toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertInstanceOf(ActorNotFound.class, ex.getCause());
        } finally {
            system.terminate();
        }
    }

    @Test
    void serializationExtensionIsLoadedViaLibraryExtensionsAndConfigKeysPresent() {
        ActorSystem system = ActorSystem.create("batch1-ext",
                ConfigFactory.parseString("tapio.actor.allow-java-serialization = on"));
        try {
            assertTrue(system.hasExtension(SerializationExtension.INSTANCE));
            Serialization ser = SerializationExtension.INSTANCE.get(system);
            assertNotNull(ser);
            assertTrue(system.settings().JvmShutdownHooks);
            assertTrue(system.dispatchers().hasDispatcher(Dispatchers.DefaultBlockingDispatcherId));
            assertEquals("io.github.espen7.tapio.dispatch.UnboundedControlAwareMailbox",
                    system.settings().config().getString(
                            "tapio.actor.mailbox.unbounded-control-aware-queue-based.mailbox-type"));
            assertTrue(new UnboundedControlAwareMailbox.MessageQueue() instanceof java.io.Serializable);

            JavaSerializer js = new JavaSerializer((ExtendedActorSystem) system);
            assertThrows(java.io.NotSerializableException.class, () -> js.toBinary(new Object()));
        } finally {
            system.terminate();
        }
    }

    @Test
    void circuitBreakerTreatsNullStageAsFailureAndHandlesHugeMaxResetTimeout() throws Exception {
        ActorSystem system = ActorSystem.create("batch1-cb");
        try {
            CircuitBreaker cb = CircuitBreaker.create(
                    system.scheduler(), 1, Duration.ofMillis(100), Duration.ofSeconds(1))
                    .withExponentialBackoff(Duration.ofDays(365_000));
            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> cb.callWithCircuitBreaker(() -> null)
                            .toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertInstanceOf(NullPointerException.class, ex.getCause());
            assertTrue(cb.isOpen());
        } finally {
            system.terminate();
        }
    }

    @Test
    void retrySupportDoesNotRetryFatalErrorWrappedInCompletionException() {
        ActorSystem system = ActorSystem.create("batch1-retry");
        try {
            AtomicInteger calls = new AtomicInteger();
            LinkageError fatal = new LinkageError("non-fatal check");
            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> RetrySupport.retry(() -> {
                                calls.incrementAndGet();
                                return CompletableFuture.failedFuture(new CompletionException(fatal));
                            }, 3, Duration.ZERO, system.dispatcher(), system.scheduler())
                            .toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
            assertTrue(ex.getCause() instanceof LinkageError);
        } finally {
            system.terminate();
        }
    }

    @Test
    void fsmStateNameThrowsBeforeStartWithAndListenerAlreadyWatchedWarns() throws Exception {
        ActorSystem system = ActorSystem.create("batch1-fsm");
        try {
            BlockingQueue<Warning> warnings = new LinkedBlockingQueue<>();
            ActorRef listener = system.actorOf(Props.create(AbstractActor.class, () -> new AbstractActor() {
                @Override
                public Receive createReceive() {
                    return receiveBuilder().match(Warning.class, warnings::add).build();
                }
            }));
            system.eventStream().subscribe(listener, Warning.class);

            ActorRef fsm = system.actorOf(Props.create(WatchedListenerFsm.class));
            ActorRef target = system.actorOf(Props.create(AbstractActor.class, () -> new AbstractActor() {
                @Override
                public Receive createReceive() {
                    return receiveBuilder().build();
                }
            }));
            Patterns.ask(fsm, new WatchFirst(target), Duration.ofSeconds(2))
                    .toCompletableFuture().get(2, TimeUnit.SECONDS);
            fsm.tell(new FSM.SubscribeTransitionCallBack(target), ActorRef.noSender);

            Warning warning = warnings.poll(2, TimeUnit.SECONDS);
            assertNotNull(warning);
            assertTrue(warning.message().toString().contains("already watched by this FSM"));
        } finally {
            system.terminate();
        }
    }

    private record WatchFirst(ActorRef ref) {
    }

    private static final class WatchedListenerFsm extends AbstractFSM<String, Integer> {
        WatchedListenerFsm() {
            boolean threw = false;
            try {
                stateName();
            } catch (IllegalStateException expected) {
                threw = true;
            }
            if (!threw) {
                throw new AssertionError("expected IllegalStateException before startWith");
            }
            startWith("idle", 0, null);
            when("idle", stateFunction()
                    .matchEvent(WatchFirst.class, (wf, data) -> {
                        getContext().watch(wf.ref());
                        return stay().replying("ok");
                    }));
            initialize();
        }
    }
}
