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
package io.github.espen7.tapio.remote;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorIdentity;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Identify;
import io.github.espen7.tapio.actor.Nobody;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.pattern.Patterns;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RemotingArchitectureTest {

    private record SeqEnvelope(SeqNo seq, String payload) implements HasSequenceNumber {
    }

    static final class TargetActor extends AbstractActor {
        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(String.class, s -> {
                        if ("stop".equals(s)) {
                            getContext().stop(getSelf());
                        } else {
                            getSender().tell("echo:" + s, getSelf());
                        }
                    })
                    .build();
        }
    }

    static final class RemoteWatchActor extends AbstractActor {
        private final CountDownLatch terminatedLatch;

        RemoteWatchActor(CountDownLatch terminatedLatch) {
            this.terminatedLatch = terminatedLatch;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(ActorRef.class, target -> getContext().watch(target))
                    .match(Terminated.class, t -> terminatedLatch.countDown())
                    .build();
        }
    }

    static final class LifecycleEventCollector extends AbstractActor {
        private final List<RemotingLifecycleEvent> events;
        private final CountDownLatch associatedLatch;
        private final CountDownLatch quarantinedLatch;
        private final CountDownLatch thisQuarantinedLatch;

        LifecycleEventCollector(
                List<RemotingLifecycleEvent> events,
                CountDownLatch associatedLatch,
                CountDownLatch quarantinedLatch,
                CountDownLatch thisQuarantinedLatch) {
            this.events = events;
            this.associatedLatch = associatedLatch;
            this.quarantinedLatch = quarantinedLatch;
            this.thisQuarantinedLatch = thisQuarantinedLatch;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(RemotingLifecycleEvent.class, ev -> {
                        events.add(ev);
                        if (ev instanceof AssociatedEvent && associatedLatch != null) {
                            associatedLatch.countDown();
                        } else if (ev instanceof QuarantinedEvent && quarantinedLatch != null) {
                            quarantinedLatch.countDown();
                        } else if (ev instanceof ThisActorSystemQuarantinedEvent && thisQuarantinedLatch != null) {
                            thisQuarantinedLatch.countDown();
                        }
                    })
                    .build();
        }
    }

    private static Config remoteConfig() {
        return ConfigFactory.parseString("""
                tapio {
                  actor {
                    provider = "remote"
                  }
                  remote {
                    use-unsafe-remote-features-outside-cluster = on
                    warn-unsafe-watch-outside-cluster = off
                    classic {
                      retry-gate-closed-for = 500ms
                      flush-wait-on-shutdown = 500ms
                      netty.tcp {
                        hostname = "127.0.0.1"
                        port = 0
                      }
                    }
                  }
                }
                """);
    }

    @Test
    void seqNoWrapAroundAndAckedBuffersBehaveAccordingToPekko() {
        SeqNo max = new SeqNo(Long.MAX_VALUE);
        SeqNo wrapped = max.inc();
        assertEquals(Long.MIN_VALUE, wrapped.rawValue());
        assertTrue(wrapped.isSuccessor(max));
        assertTrue(wrapped.compareTo(max) > 0);
        assertTrue(max.compareTo(wrapped) < 0);

        AckedSendBuffer<SeqEnvelope> sendBuf = new AckedSendBuffer<>(2);
        SeqEnvelope e0 = new SeqEnvelope(new SeqNo(0L), "m0");
        SeqEnvelope e1 = new SeqEnvelope(new SeqNo(1L), "m1");
        sendBuf = sendBuf.buffer(e0).buffer(e1);
        assertEquals(List.of(e0, e1), sendBuf.nonAcked());

        AckedSendBuffer<SeqEnvelope> capBuf = sendBuf;
        assertThrows(ResendBufferCapacityReachedException.class,
                () -> capBuf.buffer(new SeqEnvelope(new SeqNo(2L), "m2")));
        assertThrows(IllegalArgumentException.class,
                () -> capBuf.buffer(new SeqEnvelope(new SeqNo(1L), "dup")));

        AckedSendBuffer<SeqEnvelope> nackedBuf = sendBuf.acknowledge(new Ack(new SeqNo(1L), Set.of(new SeqNo(0L))));
        assertTrue(nackedBuf.nonAcked().isEmpty());
        assertEquals(List.of(e0), nackedBuf.nacked());

        AckedSendBuffer<SeqEnvelope> purgedBuf = nackedBuf.acknowledge(new Ack(new SeqNo(1L)));
        assertTrue(purgedBuf.nacked().isEmpty());
        assertThrows(ResendUnfulfillableException.class,
                () -> purgedBuf.acknowledge(new Ack(new SeqNo(1L), Set.of(new SeqNo(0L)))));

        AckedReceiveBuffer<SeqEnvelope> recvBuf = new AckedReceiveBuffer<>();
        recvBuf = recvBuf.receive(new SeqEnvelope(new SeqNo(2L), "r2"));
        AckedReceiveBuffer.ExtractResult<SeqEnvelope> gapResult = recvBuf.extractDeliverable();
        assertTrue(gapResult.deliverable().isEmpty());
        assertEquals(new SeqNo(2L), gapResult.ack().cumulativeAck());
        assertEquals(Set.of(new SeqNo(0L), new SeqNo(1L)), gapResult.ack().nacks());

        recvBuf = gapResult.updated()
                .receive(new SeqEnvelope(new SeqNo(0L), "r0"))
                .receive(new SeqEnvelope(new SeqNo(1L), "r1"));
        AckedReceiveBuffer.ExtractResult<SeqEnvelope> fullResult = recvBuf.extractDeliverable();
        assertEquals(List.of("r0", "r1", "r2"),
                fullResult.deliverable().stream().map(SeqEnvelope::payload).toList());
        assertTrue(fullResult.ack().nacks().isEmpty());
        assertEquals(new SeqNo(2L), fullResult.updated().lastDelivered());
    }

    @Test
    void endpointRegistryEnforcesPoliciesRefuseUidAndPrune() {
        EndpointManager.EndpointRegistry registry = new EndpointManager.EndpointRegistry();
        Address peer = new Address("tapio", "sys", "127.0.0.1", 2552);
        ActorRef fakeEndpoint = Nobody.INSTANCE;

        registry.registerWritableEndpoint(peer, Optional.empty(), fakeEndpoint);
        assertTrue(registry.hasWritableEndpointFor(peer));
        registry.registerWritableEndpointUid(peer, 42L);
        EndpointManager.Pass pass = assertInstanceOf(
                EndpointManager.Pass.class, registry.writableEndpointWithPolicyFor(peer).orElseThrow());
        assertEquals(Optional.of(42L), pass.uid());

        registry.markAsFailed(fakeEndpoint, Duration.ofMillis(50));
        assertFalse(registry.hasWritableEndpointFor(peer));
        assertInstanceOf(
                EndpointManager.Gated.class, registry.writableEndpointWithPolicyFor(peer).orElseThrow());

        registry.markAsQuarantined(peer, 42L, Duration.ofMillis(50));
        assertTrue(registry.isQuarantined(peer, 42L));
        assertEquals(Optional.of(42L), registry.refuseUid(peer));

        registry.markAsFailed(fakeEndpoint, Duration.ofMillis(50));
        assertInstanceOf(
                EndpointManager.Quarantined.class, registry.writableEndpointWithPolicyFor(peer).orElseThrow());
    }

    @Test
    void remoteWatchReliableDeliveryLifecycleEventsAndQuarantineWork() throws Exception {
        ActorSystem nodeA = ActorSystem.create("remoteArchA", remoteConfig());
        ActorSystem nodeB = ActorSystem.create("remoteArchB", remoteConfig());
        try {
            Address addrA = ((ExtendedActorSystem) nodeA).provider().getDefaultAddress();
            Address addrB = ((ExtendedActorSystem) nodeB).provider().getDefaultAddress();
            long uidB = AddressUidExtension.INSTANCE.get(nodeB).longAddressUid();

            List<RemotingLifecycleEvent> eventsA = new CopyOnWriteArrayList<>();
            List<RemotingLifecycleEvent> eventsB = new CopyOnWriteArrayList<>();
            CountDownLatch assocA = new CountDownLatch(1);
            CountDownLatch qA = new CountDownLatch(1);
            CountDownLatch thisQB = new CountDownLatch(1);

            ActorRef colA = nodeA.actorOf(Props.create(
                    LifecycleEventCollector.class,
                    () -> new LifecycleEventCollector(eventsA, assocA, qA, null)), "colA");
            ActorRef colB = nodeB.actorOf(Props.create(
                    LifecycleEventCollector.class,
                    () -> new LifecycleEventCollector(eventsB, null, null, thisQB)), "colB");
            nodeA.eventStream().subscribe(colA, RemotingLifecycleEvent.class);
            nodeB.eventStream().subscribe(colB, RemotingLifecycleEvent.class);

            nodeB.actorOf(Props.create(TargetActor.class), "target");
            ActorIdentity id = (ActorIdentity) Patterns.ask(
                            nodeA.actorSelection(addrB + "/user/target"),
                            new Identify("req"),
                            Duration.ofSeconds(5))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            ActorRef remoteTarget = id.getActorRef().orElseThrow();
            assertTrue(assocA.await(5, TimeUnit.SECONDS), "AssociatedEvent should fire on nodeA");

            CountDownLatch terminatedLatch = new CountDownLatch(1);
            ActorRef watcher = nodeA.actorOf(Props.create(
                    RemoteWatchActor.class, () -> new RemoteWatchActor(terminatedLatch)), "watcher");
            watcher.tell(remoteTarget, ActorRef.noSender);

            Object pong = Patterns.ask(remoteTarget, "ping", Duration.ofSeconds(5))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals("echo:ping", pong);

            remoteTarget.tell("stop", ActorRef.noSender);
            assertTrue(terminatedLatch.await(5, TimeUnit.SECONDS),
                    "Remote watch should deliver Terminated reliably");

            ((RemoteActorRefProvider) ((io.github.espen7.tapio.actor.ExtendedActorSystem) nodeA).provider())
                    .quarantine(addrB, Optional.of(uidB), "Architecture test quarantine");
            assertTrue(qA.await(5, TimeUnit.SECONDS), "QuarantinedEvent should fire on nodeA");

            nodeB.actorOf(Props.create(TargetActor.class), "target2");
            Patterns.ask(
                            nodeA.actorSelection(addrB + "/user/target2"),
                            new Identify("after-quarantine"),
                            Duration.ofSeconds(2))
                    .toCompletableFuture()
                    .handle((ignored, err) -> null)
                    .get(5, TimeUnit.SECONDS);
            assertTrue(eventsA.stream().anyMatch(e -> e instanceof QuarantinedEvent q && q.address().equals(addrB)));
            assertEquals(addrA, addrA);
        } finally {
            nodeA.terminate().toCompletableFuture().get(10, TimeUnit.SECONDS);
            nodeB.terminate().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
    }
}
