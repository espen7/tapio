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

import com.google.protobuf.ByteString;
import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.cluster.UniqueAddress;
import io.github.espen7.tapio.cluster.ddata.protobuf.ReplicatedDataSerializer;
import io.github.espen7.tapio.cluster.ddata.protobuf.ReplicatorMessageSerializer;
import io.github.espen7.tapio.serialization.Serialization;
import io.github.espen7.tapio.serialization.SerializationExtension;
import io.github.espen7.tapio.serialization.SerializerWithStringManifest;
import org.junit.jupiter.api.Test;

import java.io.NotSerializableException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 {@link ReplicatedDataSerializer} 与 {@link ReplicatorMessageSerializer} 的往返编解码与摘要确定性。
 */
class ReplicatorSerializationTest {

    private static ActorSystem createSystem(String name) {
        return ActorSystem.create(name, ConfigFactory.parseString("""
                tapio {
                  actor.provider = "local"
                }
                """));
    }

    @Test
    void roundTripsReplicatedDataTypesAndProducesDeterministicBytes() throws Exception {
        ActorSystem system = createSystem("ddata-ser-data");
        try {
            Serialization ser = SerializationExtension.INSTANCE.get(system);
            assertInstanceOf(ReplicatedDataSerializer.class, ser.serializerFor(ORSet.class));
            assertInstanceOf(ReplicatedDataSerializer.class, ser.serializerFor(LWWRegister.class));
            assertInstanceOf(ReplicatedDataSerializer.class, ser.serializerFor(VersionVector.class));
            assertInstanceOf(ReplicatedDataSerializer.class, ser.serializerFor(ORSetKey.class));
            assertInstanceOf(ReplicatedDataSerializer.class, ser.serializerFor(LWWRegisterKey.class));

            UniqueAddress n1 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 11L);
            UniqueAddress n2 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2552), 22L);
            SelfUniqueAddress sn1 = new SelfUniqueAddress(n1);
            SelfUniqueAddress sn2 = new SelfUniqueAddress(n2);

            VersionVector vv = VersionVector.create().increment(sn1).increment(sn2);
            assertEquals(vv, roundTrip(ser, vv));

            ORSet<String> setA = ORSet.<String>create().add(sn1, "b").add(sn2, "a").add(sn1, "c");
            ORSet<String> setB = ORSet.<String>create().add(sn2, "a").add(sn1, "c").add(sn1, "b");
            ORSet<String> merged1 = setA.mergeData(setB);
            ORSet<String> merged2 = setB.mergeData(setA);
            assertEquals(merged1, roundTrip(ser, merged1));

            SerializerWithStringManifest dataSer =
                    (SerializerWithStringManifest) ser.serializerFor(ORSet.class);
            assertArrayEquals(dataSer.toBinary(merged1), dataSer.toBinary(merged2));

            ORSet.AddDeltaOp<String> addDelta = new ORSet.AddDeltaOp<>(setA.resetDelta());
            assertEquals(addDelta, roundTrip(ser, addDelta));

            ORSet<String> singleRm = new ORSet<>(
                    Map.of("x", VersionVector.create(n1, 1L)), vv);
            ORSet.RemoveDeltaOp<String> rmDelta = new ORSet.RemoveDeltaOp<>(singleRm);
            assertEquals(rmDelta, roundTrip(ser, rmDelta));

            ORSet.FullStateDeltaOp<String> fullDelta = new ORSet.FullStateDeltaOp<>(ORSet.create());
            assertEquals(fullDelta, roundTrip(ser, fullDelta));

            ORSet.DeltaGroup<String> group = new ORSet.DeltaGroup<>(List.of(addDelta, rmDelta, fullDelta));
            assertEquals(group, roundTrip(ser, group));

            LWWRegister<String> reg = new LWWRegister<>(n1, "hello", 123456L);
            assertEquals(reg, roundTrip(ser, reg));

            ORSetKey<String> orKey = ORSetKey.create("k-set");
            LWWRegisterKey<String> regKey = LWWRegisterKey.create("k-reg");
            assertEquals(orKey, roundTrip(ser, orKey));
            assertEquals(regKey, roundTrip(ser, regKey));
            assertSame(Replicator.Internal.DeletedData.INSTANCE,
                    roundTrip(ser, Replicator.Internal.DeletedData.INSTANCE));
        } finally {
            system.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void roundTripsReplicatorMessagesAndDeterministicallySerializesDataEnvelope() throws Exception {
        ActorSystem system = createSystem("ddata-ser-msg");
        try {
            Serialization ser = SerializationExtension.INSTANCE.get(system);
            ReplicatorMessageSerializer msgSer =
                    assertInstanceOf(ReplicatorMessageSerializer.class,
                            ser.serializerFor(Replicator.Internal.DataEnvelope.class));

            UniqueAddress n1 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 101L);
            UniqueAddress n2 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2552), 202L);
            UniqueAddress owner = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2553), 303L);
            ORSetKey<String> key = ORSetKey.create("items");
            ORSet<String> set = ORSet.<String>create().add(new SelfUniqueAddress(n1), "v1");

            Map<UniqueAddress, PruningState> pruningA = new LinkedHashMap<>();
            pruningA.put(n2, new PruningState.PruningPerformed(99999L));
            pruningA.put(n1, new PruningState.PruningInitialized(
                    owner, Set.of(n2.address(), n1.address())));

            Map<UniqueAddress, PruningState> pruningB = new LinkedHashMap<>();
            pruningB.put(n1, new PruningState.PruningInitialized(
                    owner, Set.of(n1.address(), n2.address())));
            pruningB.put(n2, new PruningState.PruningPerformed(99999L));

            Replicator.Internal.DataEnvelope envA = new Replicator.Internal.DataEnvelope(
                    set, pruningA, VersionVector.create(n1, 5L));
            Replicator.Internal.DataEnvelope envB = new Replicator.Internal.DataEnvelope(
                    set, pruningB, VersionVector.create(n1, 5L));

            assertArrayEquals(msgSer.toBinary(envA), msgSer.toBinary(envB));
            assertEquals(envA, roundTrip(ser, envA));

            Replicator.Get<ORSet<String>> getPlus = new Replicator.Get<>(
                    key, new Replicator.ReadMajorityPlus(Duration.ofSeconds(3), 2, 1), Optional.of("ctx"));
            assertEquals(getPlus, roundTrip(ser, getPlus));

            Replicator.GetSuccess<ORSet<String>> gs = new Replicator.GetSuccess<>(key, Optional.of("r1"), set);
            assertEquals(gs, roundTrip(ser, gs));
            assertEquals(new Replicator.NotFound<>(key, Optional.of("r2")),
                    roundTrip(ser, new Replicator.NotFound<>(key, Optional.of("r2"))));
            assertEquals(new Replicator.GetFailure<>(key, Optional.empty()),
                    roundTrip(ser, new Replicator.GetFailure<>(key, Optional.empty())));

            ActorRef deadLetters = system.deadLetters();
            assertEquals(new Replicator.Subscribe<>(key, deadLetters),
                    roundTrip(ser, new Replicator.Subscribe<>(key, deadLetters)));
            assertEquals(new Replicator.Unsubscribe<>(key, deadLetters),
                    roundTrip(ser, new Replicator.Unsubscribe<>(key, deadLetters)));
            assertEquals(new Replicator.Changed<>(key, set),
                    roundTrip(ser, new Replicator.Changed<>(key, set)));

            assertEquals(new Replicator.Internal.Write("items", envA, Optional.of(n1)),
                    roundTrip(ser, new Replicator.Internal.Write("items", envA, Optional.of(n1))));
            assertSame(Replicator.Internal.WriteAck.INSTANCE, roundTrip(ser, Replicator.Internal.WriteAck.INSTANCE));
            assertSame(Replicator.Internal.WriteNack.INSTANCE, roundTrip(ser, Replicator.Internal.WriteNack.INSTANCE));
            assertSame(Replicator.Internal.DeltaNack.INSTANCE, roundTrip(ser, Replicator.Internal.DeltaNack.INSTANCE));

            assertEquals(new Replicator.Internal.Read("items", Optional.of(n1)),
                    roundTrip(ser, new Replicator.Internal.Read("items", Optional.of(n1))));
            assertEquals(new Replicator.Internal.ReadResult(Optional.of(envA)),
                    roundTrip(ser, new Replicator.Internal.ReadResult(Optional.of(envA))));

            Replicator.Internal.Status status = new Replicator.Internal.Status(
                    Map.of("items", new Replicator.Internal.DigestEntry(ByteString.copyFromUtf8("abc"), 77L)),
                    1,
                    2,
                    Optional.of(202L),
                    Optional.of(101L));
            assertEquals(status, roundTrip(ser, status));

            Replicator.Internal.Gossip gossip = new Replicator.Internal.Gossip(
                    Map.of("items", new Replicator.Internal.GossipEntry(envA, 88L)),
                    true,
                    Optional.of(202L),
                    Optional.of(101L));
            assertEquals(gossip, roundTrip(ser, gossip));

            Replicator.Internal.DeltaPropagation dp = new Replicator.Internal.DeltaPropagation(
                    n1, true, Map.of("items", new Replicator.Internal.Delta(envA, 2L, 4L)));
            assertEquals(dp, roundTrip(ser, dp));

            assertThrows(NotSerializableException.class, () -> msgSer.fromBinary(new byte[0], "UNKNOWN"));
            assertThrows(IllegalArgumentException.class, () -> msgSer.toBinary("not-a-replicator-msg"));

            ReplicatorMessageSerializer.SmallCache<String, String> cache =
                    new ReplicatorMessageSerializer.SmallCache<>(4, Duration.ofMillis(1), k -> k + "!");
            assertEquals("a!", cache.getOrAdd("a"));
            assertEquals("a!", cache.get("a"));
            Thread.sleep(5);
            cache.evict();
            assertNull(cache.get("a"));
            assertTrue(msgSer.identifier() > 0);
        } finally {
            system.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static Object roundTrip(Serialization ser, Object obj) throws NotSerializableException {
        SerializerWithStringManifest s = (SerializerWithStringManifest) ser.findSerializerFor(obj);
        String manifest = s.manifest(obj);
        byte[] bytes = s.toBinary(obj);
        return s.fromBinary(bytes, manifest);
    }
}
