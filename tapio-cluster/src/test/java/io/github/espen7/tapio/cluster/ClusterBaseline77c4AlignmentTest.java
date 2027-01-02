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

import io.github.espen7.tapio.actor.Address;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证同步至 Pekko {@code 77c49de966} 的 {@code tapio-cluster} 关键修复。
 */
class ClusterBaseline77c4AlignmentTest {

    private static UniqueAddress ua(int port, long uid) {
        return new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", port), uid);
    }

    private static Member member(UniqueAddress ua, MemberStatus status, int upNumber) {
        return new Member(ua, upNumber, status, Set.of(ClusterSettings.DcRolePrefix + "default"), "0.0.0");
    }

    @Test
    void gossipMergeKeepsLeavingOverReadyForShutdownAndTombstonesAreCommutative() {
        UniqueAddress a = ua(2551, 1L);
        UniqueAddress b = ua(2552, 2L);
        UniqueAddress c = ua(2553, 3L);

        NavigableSet<Member> set1 = new TreeSet<>(Member.ORDERING);
        set1.add(member(a, MemberStatus.Leaving, 1));
        set1.add(member(b, MemberStatus.Up, 2));

        NavigableSet<Member> set2 = new TreeSet<>(Member.ORDERING);
        set2.add(member(a, MemberStatus.ReadyForShutdown, 1));
        set2.add(member(b, MemberStatus.Up, 2));

        Gossip g1 = new Gossip(set1, GossipOverview.EMPTY, VectorClock.EMPTY, Map.of(c, 200L));
        Gossip g2 = new Gossip(set2, GossipOverview.EMPTY, VectorClock.EMPTY, Map.of(c, 100L));

        Gossip m12 = g1.merge(g2);
        Gossip m21 = g2.merge(g1);

        assertEquals(MemberStatus.Leaving, m12.member(a).status());
        assertEquals(MemberStatus.Leaving, m21.member(a).status());
        assertEquals(200L, m12.tombstones().get(c));
        assertEquals(200L, m21.tombstones().get(c));
    }

    @Test
    void reachabilityMergeHandlesEqualVersionAndPrunesAllReachableObservers() {
        UniqueAddress a = ua(2551, 1L);
        UniqueAddress b = ua(2552, 2L);
        UniqueAddress c = ua(2553, 3L);

        Reachability r1 = new Reachability(
                List.of(new Reachability.Record(a, b, Reachability.ReachabilityStatus.Unreachable, 2L)),
                Map.of(a, 2L));
        Reachability r2 = new Reachability(
                List.of(new Reachability.Record(a, b, Reachability.ReachabilityStatus.Terminated, 2L)),
                Map.of(a, 2L));

        Reachability merged = r1.merge(Set.of(a, b), r2);
        assertEquals(Reachability.ReachabilityStatus.Terminated, merged.status(a, b));

        Reachability onlyReachable = new Reachability(
                List.of(new Reachability.Record(a, b, Reachability.ReachabilityStatus.Reachable, 1L)),
                Map.of(a, 1L));
        assertTrue(onlyReachable.isAllReachable());

        Reachability filtered = r1.filterRecords(rec -> !rec.subject().equals(b));
        assertFalse(filtered.records().stream().anyMatch(rec -> rec.observer().equals(a)));

        Reachability withTwo = new Reachability(
                List.of(
                        new Reachability.Record(a, b, Reachability.ReachabilityStatus.Reachable, 1L),
                        new Reachability.Record(a, c, Reachability.ReachabilityStatus.Unreachable, 2L)),
                Map.of(a, 2L));
        Reachability pruned = withTwo.remove(Set.of(c));
        assertTrue(pruned.records().isEmpty());
    }
}
