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

import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.cluster.UniqueAddress;
import io.github.espen7.tapio.cluster.ddata.protobuf.ReplicatedDataSerializer;
import io.github.espen7.tapio.cluster.ddata.protobuf.ReplicatorMessageSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 覆盖 {@code tapio-distributed-data} 偏差修复的定向回归测试。
 */
class Batch4DDataAlignmentTest {

    private static UniqueAddress ua(int port, long uid) {
        return new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", port), uid);
    }

    @Test
    void versionVectorCompareToDistinguishesAbsentFromZeroAndMergeSkipsZero() {
        UniqueAddress n1 = ua(1001, 1L);
        VersionVector empty = VersionVector.EMPTY;
        VersionVector zero = VersionVector.create(Map.of(n1, 0L));
        assertEquals(VersionVector.Ordering.Before, empty.compareTo(zero));
        assertEquals(VersionVector.Ordering.After, zero.compareTo(empty));

        UniqueAddress n2 = ua(1002, 2L);
        VersionVector v1 = VersionVector.create(Map.of(n1, 5L));
        VersionVector v2 = VersionVector.create(Map.of(n2, 0L));
        VersionVector merged = v1.merge(v2);
        assertFalse(merged.contains(n2));
    }

    @Test
    void orSetPruningCleanupClearsDeltaAndSerializationCompressesFullSet() throws Exception {
        ActorSystem system = ActorSystem.create("batch4-ddata");
        try {
            UniqueAddress n1 = ua(1001, 1L);
            SelfUniqueAddress self = new SelfUniqueAddress(n1);
            ORSet<String> set = ORSet.<String>create().add(self, "hello");
            ORSet<String> cleaned = set.pruningCleanup(n1);
            assertTrue(cleaned.delta().isEmpty());

            ReplicatedDataSerializer ser = new ReplicatedDataSerializer((ExtendedActorSystem) system);
            byte[] bytes = ser.toBinary(set);
            assertEquals((byte) 0x1f, bytes[0]);
            assertEquals((byte) 0x8b, bytes[1]);
            @SuppressWarnings("unchecked")
            ORSet<String> restored = (ORSet<String>) ser.fromBinary(bytes, ser.manifest(set));
            assertEquals(Set.of("hello"), restored.elements());
        } finally {
            system.terminate();
        }
    }

    @Test
    void smallCacheSkipsNullSlotsAndReplicatorDataDeletedEqualsAndHashCode() {
        var cache = new ReplicatorMessageSerializer.SmallCache<String, Integer>(
                4, Duration.ofSeconds(10), String::length);
        cache.add("a", 1);
        cache.add("b", 2);
        assertEquals(1, cache.get("a"));
        assertEquals(2, cache.get("b"));
        assertNull(cache.get("missing"));

        ORSetKey<String> key = ORSetKey.create("k");
        Replicator.DataDeleted d1 = new Replicator.DataDeleted(key, Optional.of("req"));
        Replicator.DataDeleted d2 = new Replicator.DataDeleted(key, Optional.of("req"));
        Replicator.DataDeleted d3 = new Replicator.DataDeleted(key, Optional.empty());
        assertEquals(d1, d2);
        assertEquals(d1.hashCode(), d2.hashCode());
        assertNotEquals(d1, d3);
        assertEquals(0, d1.getStackTrace().length);
    }

    @Test
    void replicatorSettingsNameAndLwwRegisterReverseClock() {
        ActorSystem system = ActorSystem.create("batch4-name");
        try {
            String base = system.settings().config().getString("tapio.cluster.distributed-data.name");
            String expected = "backend" + Character.toUpperCase(base.charAt(0)) + base.substring(1);
            assertEquals(expected, ReplicatorSettings.name(system, Optional.of("backend")));

            SelfUniqueAddress self = new SelfUniqueAddress(ua(1001, 1L));
            LWWRegister<String> reg = LWWRegister.create(self, "v", LWWRegister.reverseClock());
            assertTrue(reg.timestamp() < 0L);
            assertTrue(ReplicatorMessage.class.isAssignableFrom(Replicator.GetSuccess.class));
        } finally {
            system.terminate();
        }
    }
}
