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
import io.github.espen7.tapio.actor.Address;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证同步至 Pekko {@code 2119e6719a} 的 {@code tapio-cluster} 关键行为修复。
 */
class ClusterBaseline2119AlignmentTest {

    @Test
    void leaderOfIgnoresObservationsOfDownMembers() {
        UniqueAddress a = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 1L);
        UniqueAddress b = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2552), 2L);
        UniqueAddress c = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2553), 3L);

        Member ma = new Member(a, 1, MemberStatus.Up, Set.of("dc-default"), "0.1.0");
        Member mb = new Member(b, 2, MemberStatus.Up, Set.of("dc-default"), "0.1.0");
        Member mc = new Member(c, 3, MemberStatus.Down, Set.of("dc-default"), "0.1.0");

        TreeSet<Member> members = new TreeSet<>(Member.ORDERING);
        members.addAll(List.of(ma, mb, mc));
        Reachability reach = Reachability.EMPTY.unreachable(c, a);
        Gossip gossip = new Gossip(members, new GossipOverview(Set.of(a, b), reach), VectorClock.EMPTY, Map.of());

        MembershipState stateA = new MembershipState(gossip, a, "default", 5);
        MembershipState stateB = new MembershipState(gossip, b, "default", 5);
        assertEquals(Optional.of(a), stateA.leader());
        assertEquals(Optional.of(a), stateB.leader());
    }

    @Test
    void isGossipSpeedupNeededHandlesMultiDcCorrectly() {
        UniqueAddress a1 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 1L);
        UniqueAddress a2 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2552), 2L);
        UniqueAddress b1 = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2553), 3L);

        Member ma1 = new Member(a1, 1, MemberStatus.Up, Set.of("dc-dc1"), "0.1.0");
        Member ma2 = new Member(a2, 2, MemberStatus.Up, Set.of("dc-dc1"), "0.1.0");
        Member mb1 = new Member(b1, 3, MemberStatus.Up, Set.of("dc-dc2"), "0.1.0");

        TreeSet<Member> members = new TreeSet<>(Member.ORDERING);
        members.addAll(List.of(ma1, ma2, mb1));
        Gossip seenAllLocal = new Gossip(
                members, new GossipOverview(Set.of(a1, a2), Reachability.EMPTY), VectorClock.EMPTY, Map.of());
        MembershipState state = new MembershipState(seenAllLocal, a1, "dc1", 5);
        assertFalse(state.isGossipSpeedupNeeded());
    }

    @Test
    void isDataCenterReachableReturnsFalseForTerminatedRemoteDcMember() {
        UniqueAddress a = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2551), 1L);
        UniqueAddress b = new UniqueAddress(new Address("tapio", "sys", "127.0.0.1", 2552), 2L);

        Member ma = new Member(a, 1, MemberStatus.Up, Set.of("dc-dc1"), "0.1.0");
        Member mb = new Member(b, 2, MemberStatus.Up, Set.of("dc-dc2"), "0.1.0");
        TreeSet<Member> members = new TreeSet<>(Member.ORDERING);
        members.addAll(List.of(ma, mb));

        Reachability reach = Reachability.EMPTY.terminated(a, b);
        Gossip gossip = new Gossip(members, new GossipOverview(Set.of(a), reach), VectorClock.EMPTY, Map.of());
        MembershipState state = new MembershipState(gossip, a, "dc1", 5);
        assertFalse(ClusterEvent.isDataCenterReachable(state, "dc2"));
    }

    @Test
    void joinConfigCompatCheckClusterUsesFullMatchAndFilterRequiredKeysIgnoresBadPath() {
        JoinConfigCompatCheckCluster checker = new JoinConfigCompatCheckCluster();
        Config actual = ConfigFactory.parseString("tapio.cluster.downing-provider-class = \"\"");
        Config missing = ConfigFactory.empty();
        assertInstanceOf(Invalid.class, checker.check(missing, actual));

        Config source = ConfigFactory.parseString("""
                tapio.cluster.downing-provider-class = ""
                tapio.cluster.seed-nodes = ["tapio://sys@127.0.0.1:2551"]
                """);
        ClusterSettings settings = new ClusterSettings(
                ConfigFactory.load(), "sys");
        Config filtered = JoinConfigCompatChecker.filterRequiredKeys(
                List.of("tapio.cluster.downing-provider-class", "bad..path", "tapio.cluster.seed-nodes"),
                source,
                settings);
        assertTrue(filtered.hasPath("tapio.cluster.downing-provider-class"));
        assertFalse(filtered.hasPath("tapio.cluster.seed-nodes"));
    }
}
