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
package io.github.espen7.tapio.cluster.sharding;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntitiesStore;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntityStarterManager;
import io.github.espen7.tapio.coordination.lease.Lease;
import io.github.espen7.tapio.coordination.lease.LeaseSettings;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardArchitectureTest {

    static final Map<String, LeaseController> LEASE_CONTROLLERS = new ConcurrentHashMap<>();

    static final class LeaseController {
        final BlockingQueue<CompletableFuture<Boolean>> pendingAcquires = new LinkedBlockingQueue<>();
        final AtomicInteger acquireCalls = new AtomicInteger();
        final AtomicInteger releaseCalls = new AtomicInteger();
        final AtomicReference<Consumer<Optional<Throwable>>> lostCallback = new AtomicReference<>();
        final CountDownLatch releasedLatch = new CountDownLatch(1);
    }

    public static final class ControllableLease extends Lease {
        public ControllableLease(LeaseSettings settings, ExtendedActorSystem ignoredSystem) {
            super(settings);
        }

        private LeaseController controller() {
            return LEASE_CONTROLLERS.computeIfAbsent(getSettings().leaseName(), k -> new LeaseController());
        }

        @Override
        public CompletionStage<Boolean> acquire() {
            return acquire(reason -> {
            });
        }

        @Override
        public CompletionStage<Boolean> acquire(Consumer<Optional<Throwable>> leaseLostCallback) {
            LeaseController ctrl = controller();
            ctrl.acquireCalls.incrementAndGet();
            ctrl.lostCallback.set(leaseLostCallback);
            CompletableFuture<Boolean> next = new CompletableFuture<>();
            ctrl.pendingAcquires.offer(next);
            return next;
        }

        @Override
        public CompletionStage<Boolean> release() {
            LeaseController ctrl = controller();
            ctrl.releaseCalls.incrementAndGet();
            ctrl.releasedLatch.countDown();
            return CompletableFuture.completedFuture(true);
        }

        @Override
        public boolean checkLease() {
            return true;
        }
    }

    static final class ShardParentHarness extends AbstractActor {
        private final BlockingQueue<Object> events;
        private final ActorRef shard;

        ShardParentHarness(
                BlockingQueue<Object> events,
                Props shardProps,
                String shardName) {
            this.events = events;
            this.shard = getContext().watch(getContext().actorOf(shardProps, shardName));
            events.offer(shard);
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(ShardRegion.ShardInitialized.class, events::offer)
                    .match(Terminated.class, t -> events.offer("TERMINATED:" + t.actor().path().name()))
                    .build();
        }
    }

    static final class ProbeActor extends AbstractActor {
        private final BlockingQueue<Object> inbox;

        ProbeActor(BlockingQueue<Object> inbox) {
            this.inbox = inbox;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchAny(inbox::offer)
                    .build();
        }
    }

    static final class EntityExtractor implements ShardRegion.MessageExtractor {
        @Override
        public String entityId(Object message) {
            if (message instanceof String s) {
                int idx = s.indexOf(':');
                if (idx > 0) {
                    return s.substring(idx + 1);
                }
            }
            return null;
        }

        @Override
        public Object entityMessage(Object message) {
            if (message instanceof String s) {
                int idx = s.indexOf(':');
                if (idx > 0) {
                    return s.substring(0, idx);
                }
            }
            return message;
        }

        @Override
        public String shardId(Object message) {
            return "s1";
        }
    }

    static final class ControllableEntity extends AbstractActor {
        private final String entityId;
        private final BlockingQueue<String> replies;
        private final BlockingQueue<ActorRef> customStopRefs;

        ControllableEntity(String entityId, BlockingQueue<String> replies, BlockingQueue<ActorRef> customStopRefs) {
            this.entityId = entityId;
            this.replies = replies;
            this.customStopRefs = customStopRefs;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(String.class, cmd -> {
                        if ("passivate-now".equals(cmd)) {
                            getContext().getParent().tell(new ShardRegion.Passivate("CUSTOM_STOP"), getSelf());
                        } else if ("CUSTOM_STOP".equals(cmd)) {
                            customStopRefs.offer(getSelf());
                        } else if ("EXIT".equals(cmd)) {
                            getContext().stop(getSelf());
                        } else {
                            replies.offer(entityId + ":" + cmd);
                        }
                    })
                    .build();
        }
    }

    static final class IgnoringStopEntity extends AbstractActor {
        private final BlockingQueue<String> events;

        IgnoringStopEntity(BlockingQueue<String> events) {
            this.events = events;
        }

        @Override
        public void postStop() {
            events.offer("ENTITY_STOPPED");
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(String.class, cmd -> {
                        if (!"IGNORE_STOP".equals(cmd)) {
                            events.offer("MSG:" + cmd);
                        }
                    })
                    .build();
        }
    }

    static final class FakeShardStore extends AbstractActor {
        private final BlockingQueue<StoreInteraction> interactions;

        FakeShardStore(BlockingQueue<StoreInteraction> interactions) {
            this.interactions = interactions;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .matchAny(msg -> interactions.offer(new StoreInteraction(msg, getSender(), getSelf())))
                    .build();
        }
    }

    record StoreInteraction(Object msg, ActorRef shard, ActorRef store) {
    }

    private static Config baseClusterConfig(String extra) {
        return ConfigFactory.parseString(extra + """
                tapio {
                  actor.provider = "cluster"
                  remote.classic.netty.tcp {
                    hostname = "127.0.0.1"
                    port = 0
                  }
                }
                """);
    }

    @Test
    void clusterShardingSettingsParsesShardLeaseAndRecoveryStrategy() {
        Config cfg = baseClusterConfig("""
                tapio.cluster.sharding {
                  use-lease = "my-lease-cfg"
                  lease-retry-interval = 250ms
                  entity-recovery-strategy = "constant"
                  entity-recovery-constant-rate-strategy {
                    frequency = 150ms
                    number-of-entities = 3
                  }
                }
                """);
        ActorSystem sys = ActorSystem.create("settings-shard-sys", cfg);
        try {
            ClusterShardingSettings settings = ClusterShardingSettings.create(sys);
            assertTrue(settings.leaseSettings().isPresent());
            assertEquals("my-lease-cfg", settings.leaseSettings().get().leaseImplementation());
            assertEquals(Duration.ofMillis(250), settings.leaseSettings().get().getLeaseRetryInterval());
            assertTrue(settings.coordinatorSingletonSettings().leaseUsageSettings().isEmpty());
            assertEquals("constant", settings.tuningParameters().entityRecoveryStrategy());
            assertEquals(Duration.ofMillis(150),
                    settings.tuningParameters().entityRecoveryConstantRateStrategyFrequency());
            assertEquals(3, settings.tuningParameters().entityRecoveryConstantRateStrategyNumberOfEntities());

            ClusterShardingSettings.TuningParameters baseTuning = settings.tuningParameters();
            assertThrows(IllegalArgumentException.class,
                    () -> new ClusterShardingSettings.TuningParameters(
                            baseTuning.coordinatorFailureBackoff(),
                            baseTuning.retryInterval(),
                            baseTuning.bufferSize(),
                            baseTuning.handOffTimeout(),
                            baseTuning.shardStartTimeout(),
                            baseTuning.shardFailureBackoff(),
                            baseTuning.entityRestartBackoff(),
                            baseTuning.rebalanceInterval(),
                            baseTuning.leastShardAllocationRebalanceThreshold(),
                            baseTuning.leastShardAllocationMaxSimultaneousRebalance(),
                            baseTuning.waitingForStateTimeout(),
                            baseTuning.updatingStateTimeout(),
                            "invalid-strategy",
                            baseTuning.entityRecoveryConstantRateStrategyFrequency(),
                            baseTuning.entityRecoveryConstantRateStrategyNumberOfEntities(),
                            baseTuning.coordinatorStateWriteMajorityPlus(),
                            baseTuning.coordinatorStateReadMajorityPlus(),
                            baseTuning.leastShardAllocationAbsoluteLimit(),
                            baseTuning.leastShardAllocationRelativeLimit()));
        } finally {
            try {
                sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
            } catch (Exception ignored) {
            }
        }
    }

    @Test
    void shardAwaitsLeaseStashesMessagesRetriesAndStopsOnLeaseLost() throws Exception {
        String leaseKey = "shard-lease-sys-shard-orders-s1";
        LEASE_CONTROLLERS.remove(leaseKey);
        Config cfg = baseClusterConfig("""
                tapio.cluster.sharding {
                  use-lease = "test-lease"
                  lease-retry-interval = 100ms
                }
                test-lease {
                  lease-class = "io.github.espen7.tapio.cluster.sharding.ShardArchitectureTest$ControllableLease"
                }
                """);
        ActorSystem sys = ActorSystem.create("shard-lease-sys", cfg);
        try {
            ClusterShardingSettings settings = ClusterShardingSettings.create(sys);
            BlockingQueue<Object> parentEvents = new LinkedBlockingQueue<>();
            BlockingQueue<String> replies = new LinkedBlockingQueue<>();
            BlockingQueue<ActorRef> stopRefs = new LinkedBlockingQueue<>();

            Props shardProps = Shard.props(
                    "orders",
                    "s1",
                    id -> Props.create(ControllableEntity.class, () -> new ControllableEntity(id, replies, stopRefs)),
                    settings,
                    new EntityExtractor(),
                    "CUSTOM_STOP",
                    null,
                    null);
            sys.actorOf(Props.create(ShardParentHarness.class,
                    () -> new ShardParentHarness(parentEvents, shardProps, "s1")), "parent");

            ActorRef shard = (ActorRef) parentEvents.poll(5, TimeUnit.SECONDS);
            assertNotNull(shard);

            LeaseController ctrl = LEASE_CONTROLLERS.computeIfAbsent(leaseKey, k -> new LeaseController());
            CompletableFuture<Boolean> firstAcquire = ctrl.pendingAcquires.poll(5, TimeUnit.SECONDS);
            assertNotNull(firstAcquire);

            shard.tell("first:e1", ActorRef.noSender);
            shard.tell("second:e1", ActorRef.noSender);
            assertNull(parentEvents.poll(150, TimeUnit.MILLISECONDS));
            assertNull(replies.poll(50, TimeUnit.MILLISECONDS));

            firstAcquire.complete(false);
            CompletableFuture<Boolean> secondAcquire = ctrl.pendingAcquires.poll(5, TimeUnit.SECONDS);
            assertNotNull(secondAcquire);
            assertNull(replies.poll(50, TimeUnit.MILLISECONDS));

            secondAcquire.complete(true);
            assertEquals(new ShardRegion.ShardInitialized("s1"), parentEvents.poll(5, TimeUnit.SECONDS));
            assertEquals("e1:first", replies.poll(5, TimeUnit.SECONDS));
            assertEquals("e1:second", replies.poll(5, TimeUnit.SECONDS));

            ctrl.lostCallback.get().accept(Optional.of(new RuntimeException("lease expired")));
            assertEquals("TERMINATED:s1", parentEvents.poll(5, TimeUnit.SECONDS));
            assertTrue(ctrl.releasedLatch.await(5, TimeUnit.SECONDS));
            assertEquals(1, ctrl.releaseCalls.get());
        } finally {
            LEASE_CONTROLLERS.remove(leaseKey);
            sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shardHandOffWhileAwaitingLeaseWaitsForAcquireAndReleasesDefensively() throws Exception {
        String leaseKey = "shard-handoff-lease-sys-shard-orders-s1";
        LEASE_CONTROLLERS.remove(leaseKey);
        Config cfg = baseClusterConfig("""
                tapio.cluster.sharding {
                  use-lease = "test-lease"
                  lease-retry-interval = 5s
                  handoff-timeout = 5s
                }
                test-lease {
                  lease-class = "io.github.espen7.tapio.cluster.sharding.ShardArchitectureTest$ControllableLease"
                }
                """);
        ActorSystem sys = ActorSystem.create("shard-handoff-lease-sys", cfg);
        try {
            ClusterShardingSettings settings = ClusterShardingSettings.create(sys);
            BlockingQueue<Object> parentEvents = new LinkedBlockingQueue<>();
            BlockingQueue<Object> coordinatorInbox = new LinkedBlockingQueue<>();
            ActorRef coordinatorProbe = sys.actorOf(
                    Props.create(ProbeActor.class, () -> new ProbeActor(coordinatorInbox)), "coordProbe");

            Props shardProps = Shard.props(
                    "orders",
                    "s1",
                    id -> Props.create(ControllableEntity.class,
                            () -> new ControllableEntity(id, new LinkedBlockingQueue<>(), new LinkedBlockingQueue<>())),
                    settings,
                    new EntityExtractor(),
                    "CUSTOM_STOP",
                    null,
                    null);
            sys.actorOf(Props.create(ShardParentHarness.class,
                    () -> new ShardParentHarness(parentEvents, shardProps, "s1")), "parent");

            ActorRef shard = (ActorRef) parentEvents.poll(5, TimeUnit.SECONDS);
            assertNotNull(shard);

            LeaseController ctrl = LEASE_CONTROLLERS.computeIfAbsent(leaseKey, k -> new LeaseController());
            CompletableFuture<Boolean> pendingAcquire = ctrl.pendingAcquires.poll(5, TimeUnit.SECONDS);
            assertNotNull(pendingAcquire);

            shard.tell(new ShardCoordinator.Internal.HandOff("s1"), coordinatorProbe);
            assertEquals(new ShardCoordinator.Internal.ShardStopped("s1"),
                    coordinatorInbox.poll(5, TimeUnit.SECONDS));

            assertNull(parentEvents.poll(150, TimeUnit.MILLISECONDS));
            assertEquals(0, ctrl.releaseCalls.get());

            pendingAcquire.complete(true);
            assertEquals("TERMINATED:s1", parentEvents.poll(5, TimeUnit.SECONDS));
            assertEquals(1, ctrl.releaseCalls.get());
        } finally {
            LEASE_CONTROLLERS.remove(leaseKey);
            sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shardStashesDuringRememberEntitiesRecoveryAndBatchesUpdates() throws Exception {
        Config cfg = baseClusterConfig("""
                tapio.cluster.sharding {
                  remember-entities = on
                  waiting-for-state-timeout = 5s
                  updating-state-timeout = 5s
                }
                """);
        ActorSystem sys = ActorSystem.create("shard-remember-sys", cfg);
        try {
            ClusterShardingSettings settings = ClusterShardingSettings.create(sys);
            BlockingQueue<Object> parentEvents = new LinkedBlockingQueue<>();
            BlockingQueue<Object> starterInbox = new LinkedBlockingQueue<>();
            BlockingQueue<StoreInteraction> storeInteractions = new LinkedBlockingQueue<>();
            BlockingQueue<String> replies = new LinkedBlockingQueue<>();
            BlockingQueue<ActorRef> customStopRefs = new LinkedBlockingQueue<>();

            ActorRef starterProbe = sys.actorOf(
                    Props.create(ProbeActor.class, () -> new ProbeActor(starterInbox)), "starterProbe");

            RememberEntitiesStore.Provider fakeProvider = new RememberEntitiesStore.Provider() {
                @Override
                public Props coordinatorStoreProps() {
                    return null;
                }

                @Override
                public Props shardStoreProps(String shardId) {
                    return Props.create(FakeShardStore.class, () -> new FakeShardStore(storeInteractions));
                }
            };

            Props shardProps = Shard.props(
                    "orders",
                    "s1",
                    id -> Props.create(ControllableEntity.class,
                            () -> new ControllableEntity(id, replies, customStopRefs)),
                    settings,
                    new EntityExtractor(),
                    "CUSTOM_STOP",
                    fakeProvider,
                    starterProbe);
            sys.actorOf(Props.create(ShardParentHarness.class,
                    () -> new ShardParentHarness(parentEvents, shardProps, "s1")), "parent");

            ActorRef shard = (ActorRef) parentEvents.poll(5, TimeUnit.SECONDS);
            assertNotNull(shard);

            StoreInteraction getEntitiesCall = storeInteractions.poll(5, TimeUnit.SECONDS);
            assertNotNull(getEntitiesCall);
            assertEquals(RememberEntitiesStore.ShardStore.GetEntities.INSTANCE, getEntitiesCall.msg());

            shard.tell("m1:e-1", ActorRef.noSender);
            assertNull(parentEvents.poll(150, TimeUnit.MILLISECONDS));

            getEntitiesCall.shard().tell(
                    new RememberEntitiesStore.ShardStore.RememberedEntities(Set.of("e-pre")),
                    getEntitiesCall.store());

            Object startEntitiesMsg = starterInbox.poll(5, TimeUnit.SECONDS);
            assertEquals(new RememberEntityStarterManager.StartEntities(shard, "s1", Set.of("e-pre")),
                    startEntitiesMsg);
            assertEquals(new ShardRegion.ShardInitialized("s1"), parentEvents.poll(5, TimeUnit.SECONDS));

            StoreInteraction update1 = storeInteractions.poll(5, TimeUnit.SECONDS);
            assertNotNull(update1);
            assertEquals(new RememberEntitiesStore.ShardStore.Update(Set.of("e-1"), Set.of()), update1.msg());

            shard.tell("m2:e-2", ActorRef.noSender);
            shard.tell("m3:e-1", ActorRef.noSender);
            assertNull(storeInteractions.poll(150, TimeUnit.MILLISECONDS));

            update1.shard().tell(
                    new RememberEntitiesStore.ShardStore.UpdateDone(Set.of("e-1"), Set.of()),
                    update1.store());

            assertEquals("e-1:m1", replies.poll(5, TimeUnit.SECONDS));
            assertEquals("e-1:m3", replies.poll(5, TimeUnit.SECONDS));

            StoreInteraction update2 = storeInteractions.poll(5, TimeUnit.SECONDS);
            assertNotNull(update2);
            assertEquals(new RememberEntitiesStore.ShardStore.Update(Set.of("e-2"), Set.of()), update2.msg());

            update2.shard().tell(
                    new RememberEntitiesStore.ShardStore.UpdateDone(Set.of("e-2"), Set.of()),
                    update2.store());
            assertEquals("e-2:m2", replies.poll(5, TimeUnit.SECONDS));

            shard.tell("passivate-now:e-1", ActorRef.noSender);
            ActorRef e1Ref = customStopRefs.poll(5, TimeUnit.SECONDS);
            assertNotNull(e1Ref);

            shard.tell("after-passivate:e-1", ActorRef.noSender);
            e1Ref.tell("EXIT", ActorRef.noSender);

            StoreInteraction stopUpdate = storeInteractions.poll(5, TimeUnit.SECONDS);
            assertNotNull(stopUpdate);
            assertEquals(new RememberEntitiesStore.ShardStore.Update(Set.of(), Set.of("e-1")), stopUpdate.msg());

            stopUpdate.shard().tell(
                    new RememberEntitiesStore.ShardStore.UpdateDone(Set.of(), Set.of("e-1")),
                    stopUpdate.store());

            StoreInteraction restartUpdate = storeInteractions.poll(5, TimeUnit.SECONDS);
            assertNotNull(restartUpdate);
            assertEquals(new RememberEntitiesStore.ShardStore.Update(Set.of("e-1"), Set.of()), restartUpdate.msg());

            restartUpdate.shard().tell(
                    new RememberEntitiesStore.ShardStore.UpdateDone(Set.of("e-1"), Set.of()),
                    restartUpdate.store());
            assertEquals("e-1:after-passivate", replies.poll(5, TimeUnit.SECONDS));
        } finally {
            sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shardHandOffStopperForceStopsUnresponsiveEntity() throws Exception {
        Config cfg = baseClusterConfig("""
                tapio.cluster.sharding {
                  handoff-timeout = 1s
                }
                """);
        ActorSystem sys = ActorSystem.create("shard-handoff-stopper-sys", cfg);
        try {
            ClusterShardingSettings settings = ClusterShardingSettings.create(sys);
            BlockingQueue<Object> parentEvents = new LinkedBlockingQueue<>();
            BlockingQueue<String> entityEvents = new LinkedBlockingQueue<>();
            BlockingQueue<Object> coordinatorInbox = new LinkedBlockingQueue<>();
            ActorRef coordinatorProbe = sys.actorOf(
                    Props.create(ProbeActor.class, () -> new ProbeActor(coordinatorInbox)), "coordProbe");

            Props shardProps = Shard.props(
                    "orders",
                    "s1",
                    id -> Props.create(IgnoringStopEntity.class, () -> new IgnoringStopEntity(entityEvents)),
                    settings,
                    new EntityExtractor(),
                    "IGNORE_STOP",
                    null,
                    null);
            sys.actorOf(Props.create(ShardParentHarness.class,
                    () -> new ShardParentHarness(parentEvents, shardProps, "s1")), "parent");

            ActorRef shard = (ActorRef) parentEvents.poll(5, TimeUnit.SECONDS);
            assertNotNull(shard);
            assertEquals(new ShardRegion.ShardInitialized("s1"), parentEvents.poll(5, TimeUnit.SECONDS));

            shard.tell("hello:e1", ActorRef.noSender);
            assertEquals("MSG:hello", entityEvents.poll(5, TimeUnit.SECONDS));

            shard.tell(new ShardCoordinator.Internal.HandOff("s1"), coordinatorProbe);
            assertEquals("ENTITY_STOPPED", entityEvents.poll(5, TimeUnit.SECONDS));
            assertEquals(new ShardCoordinator.Internal.ShardStopped("s1"),
                    coordinatorInbox.poll(5, TimeUnit.SECONDS));
            assertEquals("TERMINATED:s1", parentEvents.poll(5, TimeUnit.SECONDS));
        } finally {
            sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }
}
