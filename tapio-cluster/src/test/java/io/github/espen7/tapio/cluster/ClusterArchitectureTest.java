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
package io.github.espen7.tapio.cluster;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.cluster.protobuf.ClusterMessageSerializer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterArchitectureTest {

    static final class EventCollector extends AbstractActor {
        private final List<Object> events;
        private final CountDownLatch readyLatch;
        private final MemberStatus targetStatus;

        EventCollector(List<Object> events, CountDownLatch readyLatch, MemberStatus targetStatus) {
            this.events = events;
            this.readyLatch = readyLatch;
            this.targetStatus = targetStatus;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(Object.class, msg -> {
                        events.add(msg);
                        if (msg instanceof ClusterEvent.MemberUp && targetStatus == MemberStatus.Up) {
                            long upCount = events.stream()
                                    .filter(e -> e instanceof ClusterEvent.MemberUp)
                                    .count();
                            if (upCount >= 2) {
                                readyLatch.countDown();
                            }
                        } else if (msg instanceof ClusterEvent.MemberReadyForShutdown
                                && targetStatus == MemberStatus.ReadyForShutdown) {
                            long readyCount = events.stream()
                                    .filter(e -> e instanceof ClusterEvent.MemberReadyForShutdown)
                                    .count();
                            if (readyCount >= 2) {
                                readyLatch.countDown();
                            }
                        }
                    })
                    .build();
        }
    }

    private static Config clusterConfig() {
        return ConfigFactory.parseString("""
                tapio {
                  actor {
                    provider = "cluster"
                  }
                  remote.classic.netty.tcp {
                    hostname = "127.0.0.1"
                    port = 0
                  }
                  cluster {
                    periodic-tasks-initial-delay = 100ms
                    seed-node-timeout = 300ms
                    gossip-interval = 100ms
                    leader-actions-interval = 100ms
                    unreachable-nodes-reaper-interval = 100ms
                  }
                }
                """);
    }

    @Test
    void joinConfigCompatCheckClusterValidatesKeysAndSensitivePaths() {
        JoinConfigCompatCheckCluster checker = new JoinConfigCompatCheckCluster();
        Config refCluster = ConfigFactory.parseString("""
                tapio.cluster.allow-weakly-up-members = 7s
                tapio.cluster.min-nr-of-members = 1
                tapio.cluster.seed-nodes = ["tapio://sys@127.0.0.1:2551"]
                tapio.cluster.configuration-compatibility-check.enforce-on-join = on
                tapio.cluster.failure-detector.heartbeat-interval = 1s
                tapio.cluster.failure-detector.acceptable-heartbeat-pause = 3s
                tapio.cluster.failure-detector.threshold = 8.0
                tapio.cluster.multi-data-center.self-data-center = "default"
                tapio.cluster.downing-provider-class = ""
                tapio.cluster.split-brain-resolver.active-strategy = "keep-majority"
                """);
        Config matching = ConfigFactory.parseString("""
                tapio.cluster.allow-weakly-up-members = 7s
                tapio.cluster.min-nr-of-members = 1
                tapio.cluster.configuration-compatibility-check.enforce-on-join = on
                tapio.cluster.failure-detector.heartbeat-interval = 1s
                tapio.cluster.failure-detector.acceptable-heartbeat-pause = 3s
                tapio.cluster.failure-detector.threshold = 8.0
                tapio.cluster.multi-data-center.self-data-center = "default"
                tapio.cluster.downing-provider-class = ""
                tapio.cluster.split-brain-resolver.active-strategy = "keep-majority"
                """);
        Config mismatch = ConfigFactory.parseString("""
                tapio.cluster.allow-weakly-up-members = 7s
                tapio.cluster.min-nr-of-members = 1
                tapio.cluster.configuration-compatibility-check.enforce-on-join = on
                tapio.cluster.failure-detector.heartbeat-interval = 2s
                tapio.cluster.failure-detector.acceptable-heartbeat-pause = 3s
                tapio.cluster.failure-detector.threshold = 8.0
                tapio.cluster.multi-data-center.self-data-center = "default"
                tapio.cluster.downing-provider-class = ""
                tapio.cluster.split-brain-resolver.active-strategy = "keep-oldest"
                """);

        assertEquals(Valid.INSTANCE, checker.check(matching, refCluster));
        Invalid invalid = assertInstanceOf(Invalid.class, checker.check(mismatch, refCluster));
        assertTrue(invalid.errorMessages().stream().anyMatch(m -> m.contains("active-strategy")));

        ClusterSettings settings = new ClusterSettings(
                ConfigFactory.load().withFallback(refCluster), "compat-test");
        List<String> nonSensitive = JoinConfigCompatChecker.removeSensitiveKeys(refCluster, settings);
        Config filtered = JoinConfigCompatChecker.filterWithKeys(nonSensitive, refCluster);
        assertFalse(filtered.hasPath("tapio.cluster.seed-nodes"));
        assertTrue(filtered.hasPath("tapio.cluster.min-nr-of-members"));
    }

    @Test
    void membershipStateConvergenceAndGossipTargetSelectionWorkCorrectly() {
        UniqueAddress ua1 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 1L);
        UniqueAddress ua2 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2552), 2L);
        Member m1 = Member.create(ua1, Set.of("dc-default"), "0.1.0").copyUp(1);
        Member m2 = Member.create(ua2, Set.of("dc-default"), "0.1.0").copyUp(2);
        TreeSet<Member> members = new TreeSet<>(Member.ORDERING);
        members.add(m1);
        members.add(m2);

        Gossip notSeenBy2 = new Gossip(
                members,
                new GossipOverview(Set.of(ua1), Reachability.EMPTY),
                VectorClock.EMPTY.increment(Gossip.vclockName(ua1)),
                java.util.Map.of());
        MembershipState state = new MembershipState(notSeenBy2, ua1, "default", 5);
        assertFalse(state.convergence(Set.of()));

        Gossip seenByBoth = notSeenBy2.seen(ua2);
        MembershipState converged = state.copy(seenByBoth);
        assertTrue(converged.convergence(Set.of()));
        assertTrue(converged.isLeader(ua1));

        GossipTargetSelector selector = new GossipTargetSelector(0.8, 400, 0.2);
        assertEquals(ua2, selector.gossipTarget(state).orElseThrow());
        assertEquals(List.of(ua2), selector.randomNodesForFullGossip(converged, 2));
    }

    @Test
    void clusterMessageSerializerRoundTripsNewArchitectureMessages() throws Exception {
        ActorSystem sys = ActorSystem.create("ser-sys", clusterConfig());
        try {
            ClusterMessageSerializer ser = new ClusterMessageSerializer((ExtendedActorSystem) sys);

            Config cfg = ConfigFactory.parseString("tapio.version = \"1.0.0\"\ntapio.cluster.min-nr-of-members = 2");
            InternalClusterAction.InitJoin ij = new InternalClusterAction.InitJoin(cfg);
            assertEquals("IJ", ser.manifest(ij));
            Object ijDecoded = ser.fromBinary(ser.toBinary(ij), "IJ");
            InternalClusterAction.InitJoin ijOut = assertInstanceOf(InternalClusterAction.InitJoin.class, ijDecoded);
            assertEquals(2, ijOut.configOfJoiningNode().getInt("tapio.cluster.min-nr-of-members"));

            Address selfAddr = new Address("tapio", "ser-sys", "127.0.0.1", 2551);
            InternalClusterAction.InitJoinAck compatAck = new InternalClusterAction.InitJoinAck(
                    selfAddr, new InternalClusterAction.CompatibleConfig(cfg));
            assertEquals("IJA", ser.manifest(compatAck));
            InternalClusterAction.InitJoinAck compatDecoded = assertInstanceOf(
                    InternalClusterAction.InitJoinAck.class,
                    ser.fromBinary(ser.toBinary(compatAck), "IJA"));
            assertEquals(selfAddr, compatDecoded.address());
            InternalClusterAction.CompatibleConfig cc = assertInstanceOf(
                    InternalClusterAction.CompatibleConfig.class, compatDecoded.configCheck());
            assertEquals("1.0.0", cc.clusterConfig().getString("tapio.version"));

            InternalClusterAction.InitJoinAck incompatAck = new InternalClusterAction.InitJoinAck(
                    selfAddr, InternalClusterAction.IncompatibleConfig.INSTANCE);
            InternalClusterAction.InitJoinAck incompatDecoded = assertInstanceOf(
                    InternalClusterAction.InitJoinAck.class,
                    ser.fromBinary(ser.toBinary(incompatAck), "IJA"));
            assertEquals(InternalClusterAction.IncompatibleConfig.INSTANCE, incompatDecoded.configCheck());

            UniqueAddress ua = new UniqueAddress(selfAddr, 99L);
            byte[] digest = new byte[] {1, 2, 3, 4};
            InternalClusterAction.GossipStatus status = new InternalClusterAction.GossipStatus(
                    ua, new VectorClock(new TreeMap<>(java.util.Map.of("n1", 5L))), digest);
            assertEquals("GS", ser.manifest(status));
            InternalClusterAction.GossipStatus statusOut = assertInstanceOf(
                    InternalClusterAction.GossipStatus.class,
                    ser.fromBinary(ser.toBinary(status), "GS"));
            assertEquals(ua, statusOut.from());
            assertEquals(5L, statusOut.version().versions().get("n1"));
            assertArrayEquals(digest, statusOut.seenDigest());

            assertEquals("PS", ser.manifest(ClusterUserAction.PrepareForShutdown.INSTANCE));
            Object psOut = ser.fromBinary(ser.toBinary(ClusterUserAction.PrepareForShutdown.INSTANCE), "PS");
            assertEquals(ClusterUserAction.PrepareForShutdown.INSTANCE, psOut);
        } finally {
            sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void outOfOrderSeedJoinOnMemberUpInitialStateModesAndPrepareForShutdownWork() throws Exception {
        ActorSystem sys1 = ActorSystem.create("arch-sys", clusterConfig());
        ActorSystem sys2 = ActorSystem.create("arch-sys", clusterConfig());
        try {
            Cluster c1 = Cluster.get(sys1);
            Cluster c2 = Cluster.get(sys2);

            CountDownLatch upLatch1 = new CountDownLatch(1);
            CountDownLatch upLatch2 = new CountDownLatch(1);
            AtomicBoolean cb1Ran = new AtomicBoolean(false);
            AtomicBoolean cb2Ran = new AtomicBoolean(false);
            c1.registerOnMemberUp(() -> {
                cb1Ran.set(true);
                upLatch1.countDown();
            });
            c2.registerOnMemberUp(() -> {
                cb2Ran.set(true);
                upLatch2.countDown();
            });

            List<Address> seeds = List.of(c1.selfAddress(), c2.selfAddress());
            c2.joinSeedNodes(seeds);
            c1.joinSeedNodes(seeds);

            assertTrue(upLatch1.await(10, TimeUnit.SECONDS), "Node 1 callback did not run");
            assertTrue(upLatch2.await(10, TimeUnit.SECONDS), "Node 2 callback did not run");
            assertTrue(cb1Ran.get());
            assertTrue(cb2Ran.get());

            List<Object> eventReplayList = new CopyOnWriteArrayList<>();
            CountDownLatch replayUpLatch = new CountDownLatch(1);
            ActorRef replayActor = sys1.actorOf(Props.create(
                    EventCollector.class,
                    () -> new EventCollector(eventReplayList, replayUpLatch, MemberStatus.Up)),
                    "replay-collector");
            c1.subscribe(replayActor, ClusterEvent.initialStateAsEvents(), ClusterEvent.MemberEvent.class);
            assertTrue(replayUpLatch.await(5, TimeUnit.SECONDS), "InitialStateAsEvents did not replay MemberUp");
            assertFalse(eventReplayList.stream().anyMatch(e -> e instanceof ClusterEvent.CurrentClusterState));

            List<Object> shutdownEvents = new CopyOnWriteArrayList<>();
            CountDownLatch shutdownReadyLatch = new CountDownLatch(1);
            ActorRef shutdownCollector = sys1.actorOf(Props.create(
                    EventCollector.class,
                    () -> new EventCollector(shutdownEvents, shutdownReadyLatch, MemberStatus.ReadyForShutdown)),
                    "shutdown-collector");
            c1.subscribe(shutdownCollector, ClusterEvent.MemberEvent.class);

            c1.prepareForFullClusterShutdown();
            assertTrue(shutdownReadyLatch.await(10, TimeUnit.SECONDS),
                    "Members did not converge to ReadyForShutdown");
            assertTrue(shutdownEvents.stream().anyMatch(e -> e instanceof ClusterEvent.MemberPreparingForShutdown));
            assertEquals(MemberStatus.ReadyForShutdown, c1.selfMember().status());
        } finally {
            sys1.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
            sys2.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }
}
