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

import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.cluster.UniqueAddress;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证同步至 Pekko {@code 2119e6719a} 的 {@code tapio-distributed-data} 关键行为修复。
 */
class ReplicatorBaseline2119AlignmentTest {

    @Test
    void orSetPruningCleanupDropsElementsWithEmptyDot() {
        UniqueAddress removed = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 1L);
        SelfUniqueAddress self = new SelfUniqueAddress(removed);
        ORSet<String> set = ORSet.<String>create().add(self, "a");
        ORSet<String> pruned = set.pruningCleanup(removed);
        assertFalse(pruned.elementsMap().containsKey("a"));
        assertTrue(pruned.isEmpty());
    }

    @Test
    void dataEnvelopeCleansBeforeDroppingObsoletePruningPerformed() {
        UniqueAddress removed = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 1L);
        SelfUniqueAddress self = new SelfUniqueAddress(removed);
        ORSet<String> setWithRemoved = ORSet.<String>create().add(self, "stale");
        long expiredAt = System.currentTimeMillis() - 10_000L;
        Replicator.Internal.DataEnvelope withObsolete = new Replicator.Internal.DataEnvelope(
                setWithRemoved,
                Map.of(removed, new PruningState.PruningPerformed(expiredAt)),
                VersionVector.create(removed, 1L));

        Replicator.Internal.DataEnvelope cleaned = withObsolete.cleanedIfNeeded();
        assertTrue(cleaned.pruning().isEmpty());
        assertTrue(cleaned.deltaVersions().isEmpty());
        assertTrue(((ORSet<?>) cleaned.data()).elementsMap().isEmpty());

        Replicator.Internal.DataEnvelope merged = new Replicator.Internal.DataEnvelope(ORSet.create())
                .merge(withObsolete);
        assertTrue(merged.pruning().isEmpty());
        assertTrue(merged.deltaVersions().isEmpty());
        assertTrue(((ORSet<?>) merged.data()).elementsMap().isEmpty());
    }

    @Test
    void dataEnvelopeCleanDeltaStripsRemovedNodeFromOrSetDelta() {
        UniqueAddress removed = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 1L);
        SelfUniqueAddress self = new SelfUniqueAddress(removed);
        ORSet<String> updated = ORSet.<String>create().add(self, "x");
        ReplicatedDelta rawDelta = updated.delta().orElseThrow();
        Replicator.Internal.DataEnvelope env = new Replicator.Internal.DataEnvelope(
                ORSet.create(),
                Map.of(removed, new PruningState.PruningPerformed(System.currentTimeMillis() + 60_000L)),
                VersionVector.EMPTY);

        assertTrue(env.hasPruningPerformed());
        ORSet.AddDeltaOp<?> cleanedDelta = (ORSet.AddDeltaOp<?>) env.cleanDelta(rawDelta);
        assertEquals(0, cleanedDelta.underlying().elementsMap().size());
    }
}
