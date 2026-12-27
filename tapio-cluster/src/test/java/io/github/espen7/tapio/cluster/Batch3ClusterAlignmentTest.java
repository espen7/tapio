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
import io.github.espen7.tapio.ConfigurationException;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.cluster.sbr.KeepMajority;
import io.github.espen7.tapio.cluster.sbr.StaticQuorum;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 覆盖 {@code tapio-cluster} 偏差修复的定向回归测试。
 */
class Batch3ClusterAlignmentTest {

    private static Member member(String host, int port, long uid, int upNum, MemberStatus status, String dc) {
        UniqueAddress ua = new UniqueAddress(new Address("tapio", "sys", host, port), uid);
        return new Member(ua, upNum, status, Set.of(ClusterSettings.DcRolePrefix + dc), "0.0.0");
    }

    @Test
    void gossipSeenDigestUsesCommaJoinedSortedAddressesAndIsReachableChecksMembership() throws Exception {
        Member m1 = member("127.0.0.1", 1001, 1L, 1, MemberStatus.Up, "default");
        Member m2 = member("127.0.0.1", 1002, 2L, 2, MemberStatus.Up, "default");
        TreeSet<Member> ms = new TreeSet<>(Member.ORDERING);
        ms.add(m1);
        Gossip g = new Gossip(ms, new GossipOverview(Set.of(m1.uniqueAddress()), Reachability.EMPTY),
                VectorClock.EMPTY, Map.of());
        byte[] expected = MessageDigest.getInstance("SHA-1")
                .digest(m1.address().toString().getBytes(StandardCharsets.UTF_8));
        assertArrayEquals(expected, g.seenDigest());
        assertTrue(g.isReachable(m1.uniqueAddress(), m1.uniqueAddress()));
        assertFalse(g.isReachable(m1.uniqueAddress(), m2.uniqueAddress()));
    }

    @Test
    void gossipMergeDropsSingleSidedDownMemberAndPrunesBoundaryTimestamp() {
        Member m1 = member("127.0.0.1", 1001, 1L, 1, MemberStatus.Up, "default");
        Member m2Down = member("127.0.0.1", 1002, 2L, 2, MemberStatus.Down, "default");
        TreeSet<Member> s1 = new TreeSet<>(Member.ORDERING);
        s1.add(m1);
        s1.add(m2Down);
        TreeSet<Member> s2 = new TreeSet<>(Member.ORDERING);
        s2.add(m1);
        Gossip g1 = new Gossip(s1, GossipOverview.EMPTY, VectorClock.EMPTY.increment("a"), Map.of());
        Gossip g2 = new Gossip(s2, GossipOverview.EMPTY, VectorClock.EMPTY.increment("b"), Map.of(m2Down.uniqueAddress(), 100L));
        Gossip merged = g1.merge(g2);
        assertFalse(merged.hasMember(m2Down.uniqueAddress()));

        Gossip pruned = merged.pruneTombstones(100L);
        assertTrue(pruned.tombstones().isEmpty());
    }

    @Test
    void memberAgeOrderingRejectsDifferentDataCenters() {
        Member a = member("127.0.0.1", 1001, 1L, 1, MemberStatus.Up, "dc1");
        Member b = member("127.0.0.1", 1002, 2L, 2, MemberStatus.Up, "dc2");
        assertThrows(IllegalArgumentException.class, () -> Member.AGE_ORDERING.compare(a, b));
    }

    @Test
    void clusterSettingsRejectsDcRolePrefixAndInvalidMinNrOfMembers() {
        Config badRole = ConfigFactory.parseString("tapio.cluster.roles = [\"dc-custom\"]")
                .withFallback(ConfigFactory.defaultReference());
        assertThrows(ConfigurationException.class, () -> new ClusterSettings(badRole, "sys"));

        Config badMin = ConfigFactory.parseString("tapio.cluster.min-nr-of-members = 0")
                .withFallback(ConfigFactory.defaultReference());
        assertThrows(ConfigurationException.class, () -> new ClusterSettings(badMin, "sys"));
    }

    @Test
    void joinConfigCompatFilterSkipsObjectValuesAndExistsRejectsObjectKeys() {
        Config cfg = ConfigFactory.parseString("a.b = 1\na.c = 2");
        Config filtered = JoinConfigCompatChecker.filterWithKeys(List.of("a", "a.b"), cfg);
        assertFalse(filtered.hasPath("a.c"));
        assertTrue(filtered.hasPath("a.b"));
        assertTrue(JoinConfigCompatChecker.exists(List.of("a"), cfg) instanceof Invalid);
        assertTrue(JoinConfigCompatChecker.exists(List.of("a.b"), cfg) instanceof Valid);
    }

    @Test
    void keepMajorityExcludesJoiningAndStaticQuorumValidatesPositiveSize() {
        assertThrows(IllegalArgumentException.class, () -> new StaticQuorum(0, Optional.empty()));
        Member u1 = member("127.0.0.1", 1001, 1L, 1, MemberStatus.Up, "default");
        Member j1 = member("127.0.0.1", 1002, 2L, 2, MemberStatus.Joining, "default");
        KeepMajority km = new KeepMajority(Optional.empty());
        List<Member> toDown = km.decideAndSelect(Set.of(u1, j1), Set.of(j1));
        assertEquals(List.of(j1), toDown);
    }
}
