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
package io.github.espen7.tapio.dispatch;

import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorCell;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorRefWithCell;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.ActorSystemImpl;
import io.github.espen7.tapio.actor.Props;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 {@link Dispatcher} 在 executor 瞬态拒绝 mailbox 提交时会通过定时器重试而非搁浅消息。
 */
class DispatcherRetryTest {

    @Test
    void dispatcherRetriesRejectedMailboxInsteadOfStrandingIt() throws Exception {
        ActorSystem system = ActorSystem.create("dispatcher-retry-test");
        try {
            AtomicInteger attempts = new AtomicInteger();
            ExecutorService real = Executors.newSingleThreadExecutor();
            ExecutorService rejecting = new AbstractExecutorService() {
                @Override
                public void shutdown() {
                    real.shutdown();
                }

                @Override
                public List<Runnable> shutdownNow() {
                    return real.shutdownNow();
                }

                @Override
                public boolean isShutdown() {
                    return real.isShutdown();
                }

                @Override
                public boolean isTerminated() {
                    return real.isTerminated();
                }

                @Override
                public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
                    return real.awaitTermination(timeout, unit);
                }

                @Override
                public void execute(Runnable command) {
                    if (attempts.incrementAndGet() <= 2) {
                        throw new RejectedExecutionException("transient rejection");
                    }
                    real.execute(command);
                }
            };
            try {
                ActorSystemImpl impl = (ActorSystemImpl) system;
                DispatcherPrerequisites prerequisites = impl.dispatchers().prerequisites();
                MessageDispatcherConfigurator configurator = new MessageDispatcherConfigurator(
                        ConfigFactory.empty(), prerequisites) {
                    @Override
                    public MessageDispatcher dispatcher() {
                        return null;
                    }
                };
                ExecutorServiceFactoryProvider provider = new ExecutorServiceFactoryProvider() {
                    @Override
                    public ExecutorServiceFactory createExecutorServiceFactory(String id, ThreadFactory threadFactory) {
                        return () -> rejecting;
                    }
                };
                Dispatcher dispatcher = new Dispatcher(
                        configurator, "test-retry", 1, Duration.ZERO, provider, Duration.ofSeconds(1));
                CountDownLatch delivered = new CountDownLatch(1);
                ActorRef actor = system.actorOf(Props.create(LatchActor.class, () -> new LatchActor(delivered)));
                io.github.espen7.tapio.pattern.Patterns.ask(actor, "ready", Duration.ofSeconds(3))
                        .toCompletableFuture().get(3, TimeUnit.SECONDS);
                ActorCell cell = (ActorCell) ((ActorRefWithCell) actor).underlying();
                cell.mailbox().enqueue(actor, new Envelope("ping", ActorRef.noSender));
                assertTrue(dispatcher.registerForExecution(cell.mailbox(), true, false));
                assertTrue(delivered.await(5, TimeUnit.SECONDS));
                assertTrue(attempts.get() >= 3);
            } finally {
                real.shutdownNow();
            }
        } finally {
            system.terminate().toCompletableFuture().join();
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
                    .matchEquals("ready", m -> getSender().tell("ok", getSelf()))
                    .matchEquals("ping", m -> delivered.countDown())
                    .build();
        }
    }
}
