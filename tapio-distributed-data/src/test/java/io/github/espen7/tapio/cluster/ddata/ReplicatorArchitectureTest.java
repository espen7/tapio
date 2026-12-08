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
package io.github.espen7.tapio.cluster.ddata;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.UniqueAddress;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 覆盖两阶段 Gossip 摘要、Delta-CRDT、ReadRepair、已移除节点剪枝、键墓碑/过期与通配符订阅的综合测试。
 */
class ReplicatorArchitectureTest {

    static final class InboxActor extends AbstractActor {
        private final BlockingQueue<Object> queue;

        InboxActor(BlockingQueue<Object> queue) {
            this.queue = queue;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder().matchAny(queue::offer).build();
        }
    }

    static final class MemberUpCollector extends AbstractActor {
        private final Set<Address> upAddresses;
        private final int expectedCount;
        private final CountDownLatch latch;

        MemberUpCollector(Set<Address> upAddresses, int expectedCount, CountDownLatch latch) {
            this.upAddresses = upAddresses;
            this.expectedCount = expectedCount;
            this.latch = latch;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(ClusterEvent.MemberUp.class, ev -> {
                        if (upAddresses.add(ev.member().address()) && upAddresses.size() >= expectedCount) {
                            latch.countDown();
                        }
                    })
                    .build();
        }
    }

    private static Config nodeConfig(String extra) {
        return ConfigFactory.parseString(extra).withFallback(ConfigFactory.parseString("""
                tapio {
                  actor.provider = "cluster"
                  remote.classic.netty.tcp {
                    hostname = "127.0.0.1"
                    port = 0
                  }
                  cluster {
                    gossip-interval = 100ms
                    leader-actions-interval = 100ms
                    unreachable-nodes-reaper-interval = 100ms
                  }
                  cluster.distributed-data {
                    gossip-interval = 100ms
                    notify-subscribers-interval = 50ms
                  }
                }
                """));
    }

    @Test
    void handlesDeltasPruningAndDeltaPropagationSelector() {
        UniqueAddress n1 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 1L);
        UniqueAddress n2 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2552), 2L);
        UniqueAddress n3 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2553), 3L);
        SelfUniqueAddress sn1 = new SelfUniqueAddress(n1);
        SelfUniqueAddress sn2 = new SelfUniqueAddress(n2);

        ORSet<String> s1 = ORSet.<String>create().add(sn1, "a").add(sn1, "b");
        ORSet.DeltaOp delta1 = s1.delta().orElseThrow();
        ORSet<String> cleanS1 = s1.resetDelta();
        assertTrue(cleanS1.delta().isEmpty());

        ORSet<String> s2 = ORSet.<String>create().mergeDelta(delta1);
        assertEquals(Set.of("a", "b"), s2.elements());

        ORSet<String> s1AfterRemove = cleanS1.remove(sn1, "a");
        ORSet<String> s2AfterRemove = s2.mergeDelta(s1AfterRemove.delta().orElseThrow());
        assertEquals(Set.of("b"), s2AfterRemove.elements());

        ORSet<String> s2ConcurrentAdd = s2.add(sn2, "a");
        ORSet<String> concurrentMerged = s2ConcurrentAdd.mergeDelta(s1AfterRemove.delta().orElseThrow());
        assertTrue(concurrentMerged.contains("a"));
        assertTrue(concurrentMerged.contains("b"));

        ORSet<String> cleared = s2AfterRemove.clear(sn1);
        ORSet<String> afterClearConcurrent = s2ConcurrentAdd.mergeDelta(cleared.delta().orElseThrow());
        assertEquals(Set.of("a"), afterClearConcurrent.elements());
        ORSet<String> clearedAll = concurrentMerged.clear(sn1);
        assertTrue(concurrentMerged.mergeDelta(clearedAll.delta().orElseThrow()).elements().isEmpty());

        assertTrue(s1.needPruningFrom(n1));
        ORSet<String> pruned = s1.prune(n1, n2);
        assertFalse(pruned.needPruningFrom(n1));
        assertTrue(pruned.needPruningFrom(n2));
        assertEquals(Set.of("a", "b"), pruned.elements());

        PruningState pInit1 = new PruningState.PruningInitialized(n2, Set.of(n1.address()));
        PruningState pInit2 = new PruningState.PruningInitialized(n2, Set.of(n3.address()));
        PruningState pInitMerged = pInit1.merge(pInit2);
        assertEquals(Set.of(n1.address(), n3.address()),
                assertInstanceOf(PruningState.PruningInitialized.class, pInitMerged).seen());

        PruningState pPerfLow = new PruningState.PruningPerformed(100L);
        PruningState pPerfHigh = new PruningState.PruningPerformed(200L);
        assertEquals(pPerfHigh, pPerfLow.merge(pPerfHigh));
        assertEquals(pPerfLow, pInitMerged.merge(pPerfLow));

        List<UniqueAddress> peers = List.of(n2, n3);
        DeltaPropagationSelector selector = new DeltaPropagationSelector() {
            @Override
            public int gossipIntervalDivisor() {
                return 5;
            }

            @Override
            public List<UniqueAddress> allNodes() {
                return peers;
            }

            @Override
            public Replicator.Internal.DeltaPropagation createDeltaPropagation(Map<String, DeltaEntry> deltas) {
                Map<String, Replicator.Internal.Delta> mapped = new HashMap<>();
                for (Map.Entry<String, DeltaEntry> e : deltas.entrySet()) {
                    mapped.put(e.getKey(), new Replicator.Internal.Delta(
                            new Replicator.Internal.DataEnvelope(e.getValue().delta()),
                            e.getValue().fromSeqNr(),
                            e.getValue().toSeqNr()));
                }
                return new Replicator.Internal.DeltaPropagation(n1, false, mapped);
            }

            @Override
            public int maxDeltaSize() {
                return 3;
            }
        };

        ORSet<String> d1 = ORSet.<String>create().add(sn1, "x");
        ORSet<String> d2 = d1.resetDelta().remove(sn1, "x");
        ORSet<String> d3 = d2.resetDelta().add(sn1, "z");
        selector.update("k1", d1.delta().orElseThrow());
        selector.update("k1", d2.delta().orElseThrow());
        selector.update("k1", d3.delta().orElseThrow());
        Map<UniqueAddress, Replicator.Internal.DeltaPropagation> prop = selector.collectPropagations();
        assertEquals(2, prop.size());
        assertSame(Replicator.Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER,
                prop.get(n2).deltas().get("k1").dataEnvelope().data());
        assertTrue(selector.hasDeltaEntries("k1"));
        selector.cleanupDeltaEntries();
        assertFalse(selector.hasDeltaEntries("k1"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void supportsTombstonesWildcardSubscriptionsKeyIdsFailureAndExpiryLocally() throws Exception {
        ActorSystem sys = ActorSystem.create("ddata-local-features", nodeConfig("""
                tapio.cluster.distributed-data {
                  gossip-interval = 50ms
                  notify-subscribers-interval = 50ms
                  expire-keys-after-inactivity {
                    "temp-*" = 120ms
                  }
                }
                """));
        try {
            Cluster cluster = Cluster.get(sys);
            BlockingQueue<Object> replies = new LinkedBlockingQueue<>();
            ActorRef inbox = sys.actorOf(Props.create(InboxActor.class, () -> new InboxActor(replies)), "inbox");
            CountDownLatch selfUp = new CountDownLatch(1);
            ActorRef upCollector = sys.actorOf(Props.create(
                    MemberUpCollector.class, () -> new MemberUpCollector(ConcurrentHashMap.newKeySet(), 1, selfUp)));
            cluster.subscribe(upCollector, ClusterEvent.MemberUp.class);
            cluster.join(cluster.selfAddress());
            assertTrue(selfUp.await(5, TimeUnit.SECONDS));

            DistributedData dd = DistributedData.get(sys);
            ActorRef rep = dd.replicator();
            SelfUniqueAddress selfUa = dd.selfUniqueAddress();

            rep.tell(Replicator.getReplicaCount(), inbox);
            Replicator.ReplicaCount rc = assertInstanceOf(
                    Replicator.ReplicaCount.class, replies.poll(5, TimeUnit.SECONDS));
            assertEquals(1, rc.n());

            ORSetKey<String> wildSubKey = ORSetKey.create("item-*");
            BlockingQueue<Object> wildEvents = new LinkedBlockingQueue<>();
            ActorRef wildSub = sys.actorOf(Props.create(InboxActor.class, () -> new InboxActor(wildEvents)));
            rep.tell(new Replicator.Subscribe<>(wildSubKey, wildSub), ActorRef.noSender);

            ORSetKey<String> item1 = ORSetKey.create("item-1");
            rep.tell(new Replicator.Update<>(
                    item1, ORSet.create(), Replicator.writeLocal(), s -> s.add(selfUa, "v1")), inbox);
            assertInstanceOf(Replicator.UpdateSuccess.class, replies.poll(5, TimeUnit.SECONDS));

            Object wildMsg = pollUntil(wildEvents, m -> m instanceof Replicator.Changed<?>, 5);
            Replicator.Changed<?> changed = assertInstanceOf(Replicator.Changed.class, wildMsg);
            assertEquals("item-1", changed.key().id());
            assertEquals(Set.of("v1"), ((ORSet<String>) changed.dataValue()).elements());

            rep.tell(Replicator.GetKeyIds.INSTANCE, inbox);
            Replicator.GetKeyIdsResult ids = assertInstanceOf(
                    Replicator.GetKeyIdsResult.class, replies.poll(5, TimeUnit.SECONDS));
            assertEquals(Set.of("item-1"), ids.keyIds());

            rep.tell(new Replicator.Update<>(
                    item1, ORSet.create(), new Replicator.WriteTo(3, Duration.ofSeconds(1)),
                    s -> s.add(selfUa, "v2")), inbox);
            assertInstanceOf(Replicator.UpdateTimeout.class, replies.poll(5, TimeUnit.SECONDS));

            rep.tell(new Replicator.Get<>(item1, new Replicator.ReadFrom(3, Duration.ofSeconds(1))), inbox);
            assertInstanceOf(Replicator.GetFailure.class, replies.poll(5, TimeUnit.SECONDS));

            rep.tell(new Replicator.Delete<>(item1, Replicator.writeLocal()), inbox);
            assertInstanceOf(Replicator.DeleteSuccess.class, replies.poll(5, TimeUnit.SECONDS));

            Object delNotice = pollUntil(wildEvents, m -> m instanceof Replicator.Deleted<?>, 5);
            assertEquals("item-1", assertInstanceOf(Replicator.Deleted.class, delNotice).key().id());

            rep.tell(new Replicator.Get<>(item1, Replicator.readLocal()), inbox);
            assertInstanceOf(Replicator.GetDataDeleted.class, replies.poll(5, TimeUnit.SECONDS));

            rep.tell(new Replicator.Update<>(
                    item1, ORSet.create(), Replicator.writeLocal(), s -> s.add(selfUa, "v3")), inbox);
            assertInstanceOf(Replicator.UpdateDataDeleted.class, replies.poll(5, TimeUnit.SECONDS));

            rep.tell(new Replicator.Delete<>(item1, Replicator.writeLocal()), inbox);
            assertInstanceOf(Replicator.DataDeleted.class, replies.poll(5, TimeUnit.SECONDS));

            ORSetKey<String> tempKey = ORSetKey.create("temp-cache");
            BlockingQueue<Object> tempEvents = new LinkedBlockingQueue<>();
            ActorRef tempSub = sys.actorOf(Props.create(InboxActor.class, () -> new InboxActor(tempEvents)));
            rep.tell(new Replicator.Subscribe<>(tempKey, tempSub), ActorRef.noSender);
            rep.tell(new Replicator.Update<>(
                    tempKey, ORSet.create(), Replicator.writeLocal(), s -> s.add(selfUa, "transient")), inbox);
            assertInstanceOf(Replicator.UpdateSuccess.class, replies.poll(5, TimeUnit.SECONDS));

            Object expiredMsg = pollUntil(tempEvents, m -> m instanceof Replicator.Expired<?>, 5);
            assertEquals(tempKey, assertInstanceOf(Replicator.Expired.class, expiredMsg).key());
        } finally {
            sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void convergesViaTwoPhaseDigestGossipWhenDeltaCrdtIsDisabled() throws Exception {
        Config cfg = nodeConfig("tapio.cluster.distributed-data.delta-crdt.enabled = off");
        ActorSystem sys1 = ActorSystem.create("ddata-digest-gossip", cfg);
        ActorSystem sys2 = ActorSystem.create("ddata-digest-gossip", cfg);
        try {
            Cluster c1 = Cluster.get(sys1);
            Cluster c2 = Cluster.get(sys2);
            CountDownLatch upLatch = new CountDownLatch(1);
            ActorRef upCollector = sys1.actorOf(Props.create(
                    MemberUpCollector.class, () -> new MemberUpCollector(ConcurrentHashMap.newKeySet(), 2, upLatch)));
            c1.subscribe(upCollector, ClusterEvent.MemberUp.class);
            List<Address> seeds = List.of(c1.selfAddress(), c2.selfAddress());
            c1.joinSeedNodes(seeds);
            c2.joinSeedNodes(seeds);
            assertTrue(upLatch.await(10, TimeUnit.SECONDS));

            DistributedData dd1 = DistributedData.get(sys1);
            DistributedData dd2 = DistributedData.get(sys2);
            ORSetKey<String> key = ORSetKey.create("gossip-only");

            BlockingQueue<Object> subQueue2 = new LinkedBlockingQueue<>();
            ActorRef sub2 = sys2.actorOf(Props.create(InboxActor.class, () -> new InboxActor(subQueue2)));
            dd2.replicator().tell(new Replicator.Subscribe<>(key, sub2), ActorRef.noSender);

            BlockingQueue<Object> replies1 = new LinkedBlockingQueue<>();
            ActorRef reply1 = sys1.actorOf(Props.create(InboxActor.class, () -> new InboxActor(replies1)));
            dd1.replicator().tell(new Replicator.Update<>(
                    key, ORSet.create(), Replicator.writeLocal(), s -> s.add(dd1.selfUniqueAddress(), "synced")),
                    reply1);
            assertInstanceOf(Replicator.UpdateSuccess.class, replies1.poll(5, TimeUnit.SECONDS));

            Object ev = pollUntil(subQueue2,
                    m -> m instanceof Replicator.Changed<?> c && ((ORSet<String>) c.dataValue()).contains("synced"),
                    10);
            assertEquals(Set.of("synced"),
                    ((ORSet<String>) assertInstanceOf(Replicator.Changed.class, ev).dataValue()).elements());
        } finally {
            sys1.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
            sys2.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void readMajorityRepairsLocalReplicaViaReadRepairBeforeGetSuccess() throws Exception {
        Config cfg = nodeConfig("""
                tapio.cluster.distributed-data {
                  gossip-interval = 60s
                  delta-crdt.enabled = off
                }
                """);
        ActorSystem sys1 = ActorSystem.create("ddata-read-repair", cfg);
        ActorSystem sys2 = ActorSystem.create("ddata-read-repair", cfg);
        try {
            Cluster c1 = Cluster.get(sys1);
            Cluster c2 = Cluster.get(sys2);
            CountDownLatch up1 = new CountDownLatch(1);
            CountDownLatch up2 = new CountDownLatch(1);
            c1.subscribe(sys1.actorOf(Props.create(
                    MemberUpCollector.class, () -> new MemberUpCollector(ConcurrentHashMap.newKeySet(), 2, up1))),
                    ClusterEvent.MemberUp.class);
            c2.subscribe(sys2.actorOf(Props.create(
                    MemberUpCollector.class, () -> new MemberUpCollector(ConcurrentHashMap.newKeySet(), 2, up2))),
                    ClusterEvent.MemberUp.class);
            List<Address> seeds = List.of(c1.selfAddress(), c2.selfAddress());
            c1.joinSeedNodes(seeds);
            c2.joinSeedNodes(seeds);
            assertTrue(up1.await(10, TimeUnit.SECONDS));
            assertTrue(up2.await(10, TimeUnit.SECONDS));

            DistributedData dd1 = DistributedData.get(sys1);
            DistributedData dd2 = DistributedData.get(sys2);
            pollReplicaCountTwo(dd1.replicator(), sys1);
            pollReplicaCountTwo(dd2.replicator(), sys2);

            ORSetKey<String> key = ORSetKey.create("repair-key");
            BlockingQueue<Object> r1 = new LinkedBlockingQueue<>();
            ActorRef a1 = sys1.actorOf(Props.create(InboxActor.class, () -> new InboxActor(r1)));
            dd1.replicator().tell(new Replicator.Update<>(
                    key, ORSet.create(), Replicator.writeLocal(), s -> s.add(dd1.selfUniqueAddress(), "from-1")),
                    a1);
            assertInstanceOf(Replicator.UpdateSuccess.class, r1.poll(5, TimeUnit.SECONDS));

            BlockingQueue<Object> r2 = new LinkedBlockingQueue<>();
            ActorRef a2 = sys2.actorOf(Props.create(InboxActor.class, () -> new InboxActor(r2)));
            dd2.replicator().tell(new Replicator.Get<>(key, new Replicator.ReadAll(Duration.ofSeconds(5))), a2);
            Replicator.GetSuccess<ORSet<String>> allResp = assertInstanceOf(
                    Replicator.GetSuccess.class, r2.poll(5, TimeUnit.SECONDS));
            assertEquals(Set.of("from-1"), allResp.get(key).elements());

            dd2.replicator().tell(new Replicator.Get<>(key, Replicator.readLocal()), a2);
            Replicator.GetSuccess<ORSet<String>> localResp = assertInstanceOf(
                    Replicator.GetSuccess.class, r2.poll(5, TimeUnit.SECONDS));
            assertEquals(Set.of("from-1"), localResp.get(key).elements());
        } finally {
            sys1.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
            sys2.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static void pollReplicaCountTwo(ActorRef replicator, ActorSystem sys) throws Exception {
        BlockingQueue<Object> q = new LinkedBlockingQueue<>();
        ActorRef probe = sys.actorOf(Props.create(InboxActor.class, () -> new InboxActor(q)));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            replicator.tell(Replicator.getReplicaCount(), probe);
            Object resp = q.poll(200, TimeUnit.MILLISECONDS);
            if (resp instanceof Replicator.ReplicaCount rc && rc.n() == 2) {
                return;
            }
        }
        throw new AssertionError("Replicator did not observe 2 replicas within timeout");
    }

    private static Object pollUntil(
            BlockingQueue<Object> queue, java.util.function.Predicate<Object> predicate, long timeoutSeconds)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < deadline) {
            Object msg = queue.poll(100, TimeUnit.MILLISECONDS);
            if (msg != null && predicate.test(msg)) {
                return msg;
            }
        }
        throw new AssertionError("Expected matching message within " + timeoutSeconds + "s");
    }
}
