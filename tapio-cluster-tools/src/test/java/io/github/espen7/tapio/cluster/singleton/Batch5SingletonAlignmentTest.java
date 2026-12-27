/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.espen7.tapio.cluster.singleton;

import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.PoisonPill;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.dispatch.Dispatchers;
import io.github.espen7.tapio.event.Error;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 覆盖 {@code tapio-cluster-tools} 偏差修复的定向回归测试。
 */
class Batch5SingletonAlignmentTest {

    private static final class DummyActor extends AbstractActor {
        @Override
        public Receive createReceive() {
            return receiveBuilder().build();
        }
    }

    private static final class ErrorListener extends AbstractActor {
        private final CountDownLatch latch;

        ErrorListener(CountDownLatch latch) {
            this.latch = latch;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(Error.class, err -> {
                        Throwable cause = err.cause();
                        while (cause != null) {
                            if (cause instanceof IllegalArgumentException
                                    && cause.getMessage() != null
                                    && cause.getMessage().contains("doesn't have the role [missing-role]")) {
                                latch.countDown();
                                break;
                            }
                            cause = cause.getCause();
                        }
                    })
                    .build();
        }
    }

    @Test
    void propsUseInternalDispatcherAndTerminationMessagesRecordExists() throws Exception {
        var cfg = ConfigFactory.parseString("""
                tapio.actor.provider = "cluster"
                tapio.remote.classic.netty.tcp {
                  hostname = "127.0.0.1"
                  port = 0
                }
                """);
        ActorSystem system = ActorSystem.create("batch5-singleton", cfg);
        try {
            var mgrSettings = ClusterSingletonManagerSettings.create(system);
            Props mgrProps = ClusterSingletonManager.props(
                    Props.create(DummyActor.class), PoisonPill.getInstance(), mgrSettings);
            assertEquals(Dispatchers.InternalDispatcherId, mgrProps.dispatcher());

            var proxySettings = ClusterSingletonProxySettings.create(system);
            Props proxyProps = ClusterSingletonProxy.props("/user/mgr", proxySettings);
            assertEquals(Dispatchers.InternalDispatcherId, proxyProps.dispatcher());

            var tm = new ClusterSingletonManager.Internal.TerminationMessages("normal", "leaseLost");
            assertEquals("normal", tm.normal());
            assertEquals("leaseLost", tm.leaseLost());

            var stuck = new ClusterSingletonManagerIsStuck("stuck");
            assertTrue(stuck.getMessage().contains("stuck"));

            CountDownLatch roleErrorLatch = new CountDownLatch(1);
            ActorRef listener = system.actorOf(
                    Props.create(ErrorListener.class, () -> new ErrorListener(roleErrorLatch)),
                    "errorListener");
            system.eventStream().subscribe(listener, Error.class);
            var bad = mgrSettings.withRole("missing-role");
            system.actorOf(ClusterSingletonManager.props(
                    Props.create(DummyActor.class), PoisonPill.getInstance(), bad), "badMgr");
            assertTrue(roleErrorLatch.await(5, TimeUnit.SECONDS),
                    "Expected IllegalArgumentException for missing role in ClusterSingletonManager");
        } finally {
            system.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }
}
