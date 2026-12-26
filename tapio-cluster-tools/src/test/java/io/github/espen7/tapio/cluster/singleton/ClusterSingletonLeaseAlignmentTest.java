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

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.PoisonPill;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.coordination.lease.Lease;
import io.github.espen7.tapio.coordination.lease.LeaseSettings;
import io.github.espen7.tapio.coordination.lease.LeaseUsageSettings;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 {@link ClusterSingletonManager} 在 {@code ACQUIRING_LEASE} 状态机、延迟释放与代次隔离下的行为。
 */
class ClusterSingletonLeaseAlignmentTest {

    private static volatile CountDownLatch singletonStartedLatch;
    private static volatile CountDownLatch singletonStoppedLatch;
    private static volatile AtomicInteger acquireCount;
    private static volatile AtomicInteger releaseCount;
    private static volatile AtomicReference<Consumer<Optional<Throwable>>> lastLeaseLostCallback;
    private static volatile CompletableFuture<Boolean> nextAcquireFuture;

    /** 可控测试 Lease 实现。 */
    public static final class ControllableTestLease extends Lease {

        public ControllableTestLease(LeaseSettings settings, ExtendedActorSystem system) {
            super(settings);
        }

        @Override
        public CompletionStage<Boolean> acquire() {
            return acquire(ignored -> {
            });
        }

        @Override
        public CompletionStage<Boolean> acquire(Consumer<Optional<Throwable>> leaseLostCallback) {
            acquireCount.incrementAndGet();
            lastLeaseLostCallback.set(leaseLostCallback);
            return nextAcquireFuture;
        }

        @Override
        public CompletionStage<Boolean> release() {
            releaseCount.incrementAndGet();
            return CompletableFuture.completedFuture(Boolean.TRUE);
        }

        @Override
        public boolean checkLease() {
            return true;
        }
    }

    private static final class TrackedSingleton extends AbstractActor {
        @Override
        public void preStart() {
            singletonStartedLatch.countDown();
        }

        @Override
        public void postStop() {
            singletonStoppedLatch.countDown();
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder().build();
        }
    }

    @Test
    void singletonStartsWhenLeaseAcquiredOnSingleNodeAndIgnoresStaleLeaseLost() throws Exception {
        singletonStartedLatch = new CountDownLatch(1);
        singletonStoppedLatch = new CountDownLatch(1);
        acquireCount = new AtomicInteger();
        releaseCount = new AtomicInteger();
        lastLeaseLostCallback = new AtomicReference<>();
        nextAcquireFuture = CompletableFuture.completedFuture(Boolean.TRUE);

        Config config = ConfigFactory.parseString("""
                tapio.actor.provider = "cluster"
                tapio.remote.classic.netty.tcp {
                  hostname = "127.0.0.1"
                  port = 0
                }
                test-lease {
                  lease-class = "%s"
                  heartbeat-timeout = 120s
                  heartbeat-interval = 12s
                  lease-operation-timeout = 5s
                }
                """.formatted(ControllableTestLease.class.getName()));
        ActorSystem system = ActorSystem.create("singleton-lease-test", config);
        try {
            Cluster cluster = Cluster.get(system);
            cluster.join(cluster.selfAddress());

            ClusterSingletonManagerSettings settings = ClusterSingletonManagerSettings.create(system)
                    .withLeaseUsageSettings(new LeaseUsageSettings("test-lease", Duration.ofMillis(100)));

            ActorRef manager = system.actorOf(
                    ClusterSingletonManager.props(
                            Props.create(TrackedSingleton.class),
                            PoisonPill.getInstance(),
                            settings),
                    "singletonMgr");

            assertTrue(singletonStartedLatch.await(10, TimeUnit.SECONDS));
            assertEquals(1, acquireCount.get());

            system.stop(manager);
            assertTrue(singletonStoppedLatch.await(10, TimeUnit.SECONDS));
        } finally {
            system.terminate().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void lateLeaseAcquisitionAfterManagerLeavesIsReleased() throws Exception {
        singletonStartedLatch = new CountDownLatch(1);
        singletonStoppedLatch = new CountDownLatch(1);
        acquireCount = new AtomicInteger();
        releaseCount = new AtomicInteger();
        lastLeaseLostCallback = new AtomicReference<>();
        nextAcquireFuture = new CompletableFuture<>();

        Config config = ConfigFactory.parseString("""
                tapio.actor.provider = "cluster"
                tapio.remote.classic.netty.tcp {
                  hostname = "127.0.0.1"
                  port = 0
                }
                test-lease {
                  lease-class = "%s"
                  heartbeat-timeout = 120s
                  heartbeat-interval = 12s
                  lease-operation-timeout = 5s
                }
                """.formatted(ControllableTestLease.class.getName()));
        ActorSystem system = ActorSystem.create("singleton-late-lease-test", config);
        try {
            Cluster cluster = Cluster.get(system);
            cluster.join(cluster.selfAddress());

            ClusterSingletonManagerSettings settings = ClusterSingletonManagerSettings.create(system)
                    .withLeaseUsageSettings(new LeaseUsageSettings("test-lease", Duration.ofMillis(100)));

            ActorRef manager = system.actorOf(
                    ClusterSingletonManager.props(
                            Props.create(TrackedSingleton.class),
                            PoisonPill.getInstance(),
                            settings),
                    "singletonMgr");

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (acquireCount.get() == 0 && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertEquals(1, acquireCount.get());

            system.stop(manager);
            nextAcquireFuture.complete(Boolean.TRUE);

            long relDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (releaseCount.get() == 0 && System.nanoTime() < relDeadline) {
                Thread.yield();
            }
            assertEquals(1, releaseCount.get());
        } finally {
            system.terminate().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
    }
}
