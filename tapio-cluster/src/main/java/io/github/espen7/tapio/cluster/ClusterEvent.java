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
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.annotation.DoNotInherit;
import io.github.espen7.tapio.annotation.InternalApi;

import java.io.Serial;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;

/**
 * 集群领域事件体系，供 {@link Cluster#subscribe} 订阅。
 */
public final class ClusterEvent {
    private ClusterEvent() {
    }

    /** 订阅初始状态推送模式。 */
    public enum SubscriptionInitialStateMode {
        /** 先发送一次 {@link CurrentClusterState} 快照。 */
        InitialStateAsSnapshot,
        /** 将当前集群状态合成为等价的历史领域事件序列发送。 */
        InitialStateAsEvents
    }

    /** Java API：快照初始状态模式。 */
    public static SubscriptionInitialStateMode initialStateAsSnapshot() {
        return SubscriptionInitialStateMode.InitialStateAsSnapshot;
    }

    /** Java API：事件回放初始状态模式。 */
    public static SubscriptionInitialStateMode initialStateAsEvents() {
        return SubscriptionInitialStateMode.InitialStateAsEvents;
    }

    /**
     * 集群领域事件标记接口。
     */
    @DoNotInherit
    public interface ClusterDomainEvent extends DeadLetterSuppression {
    }

    /**
     * 当前集群状态快照。
     *
     * @param members 有序成员集合
     * @param unreachable 不可达成员集合
     * @param seenBy 已见过当前 Gossip 的节点地址集合
     * @param leader 当前数据中心 Leader 地址（可能为空）
     * @param roleLeaderMap 角色到 Leader 地址的映射
     */
    public record CurrentClusterState(
            NavigableSet<Member> members,
            Set<Member> unreachable,
            Set<Address> seenBy,
            Optional<Address> leader,
            Map<String, Optional<Address>> roleLeaderMap) implements Serializable {
        @Serial
        private static final long serialVersionUID = 2L;

        public static final CurrentClusterState EMPTY = new CurrentClusterState(
                Collections.unmodifiableNavigableSet(new TreeSet<>(Member.ORDERING)),
                Set.of(),
                Set.of(),
                Optional.empty(),
                Map.of());

        public CurrentClusterState {
            TreeSet<Member> sorted = new TreeSet<>(Member.ORDERING);
            sorted.addAll(Objects.requireNonNull(members, "members"));
            members = Collections.unmodifiableNavigableSet(sorted);
            unreachable = Set.copyOf(Objects.requireNonNull(unreachable, "unreachable"));
            seenBy = Set.copyOf(Objects.requireNonNull(seenBy, "seenBy"));
            leader = Objects.requireNonNull(leader, "leader");
            roleLeaderMap = Map.copyOf(Objects.requireNonNull(roleLeaderMap, "roleLeaderMap"));
        }

        /** Java API：获取成员列表。 */
        public Iterable<Member> getMembers() {
            return members;
        }

        /** Java API：获取不可达成员集合。 */
        public Set<Member> getUnreachable() {
            return unreachable;
        }

        /** Java API：获取已见地址集合。 */
        public Set<Address> getSeenBy() {
            return seenBy;
        }

        /** Java API：获取 Leader 地址（无时返回 {@code null}）。 */
        public Address getLeader() {
            return leader.orElse(null);
        }

        /** Java API：获取指定角色的 Leader 地址（无时返回 {@code null}）。 */
        public Address getRoleLeader(String role) {
            return roleLeaderMap.getOrDefault(role, Optional.empty()).orElse(null);
        }
    }

    /** 成员状态变更事件基接口。 */
    @DoNotInherit
    public interface MemberEvent extends ClusterDomainEvent {
        /** 返回发生状态变更的成员。 */
        Member member();
    }

    /** 成员加入中事件。 */
    public record MemberJoined(Member member) implements MemberEvent {
    }

    /** 成员弱可达就绪事件。 */
    public record MemberWeaklyUp(Member member) implements MemberEvent {
    }

    /** 成员上线（Up）事件。 */
    public record MemberUp(Member member) implements MemberEvent {
    }

    /** 成员开始离开事件。 */
    public record MemberLeft(Member member) implements MemberEvent {
    }

    /** 成员即将退出事件。 */
    public record MemberExited(Member member) implements MemberEvent {
    }

    /** 成员被标记为 Down 事件。 */
    public record MemberDowned(Member member) implements MemberEvent {
    }

    /**
     * 成员已被移除事件。
     *
     * @param member 被移除的成员
     * @param previousStatus 移除前的状态
     */
    public record MemberRemoved(Member member, MemberStatus previousStatus) implements MemberEvent {
    }

    /** 成员准备关闭事件。 */
    public record MemberPreparingForShutdown(Member member) implements MemberEvent {
    }

    /** 成员已就绪关闭事件。 */
    public record MemberReadyForShutdown(Member member) implements MemberEvent {
    }

    /** 可达性变更事件基接口。 */
    @DoNotInherit
    public interface ReachabilityEvent extends ClusterDomainEvent {
        /** 返回可达性发生变化的成员。 */
        Member member();
    }

    /** 成员变为不可达事件。 */
    public record UnreachableMember(Member member) implements ReachabilityEvent {
    }

    /** 成员恢复可达事件。 */
    public record ReachableMember(Member member) implements ReachabilityEvent {
    }

    /**
     * 数据中心 Leader 变更事件。
     *
     * @param leader 新 Leader 地址（无 Leader 时为空）
     */
    public record LeaderChanged(Optional<Address> leader) implements ClusterDomainEvent {
        /** Java API：返回 Leader 地址（无时为 {@code null}）。 */
        public Address getLeader() {
            return leader.orElse(null);
        }
    }

    /**
     * 角色 Leader 变更事件。
     *
     * @param role 角色名
     * @param leader 新角色 Leader 地址
     */
    public record RoleLeaderChanged(String role, Optional<Address> leader) implements ClusterDomainEvent {
        /** Java API：返回角色 Leader 地址（无时为 {@code null}）。 */
        public Address getLeader() {
            return leader.orElse(null);
        }
    }

    /** 本节点正在关闭集群连接的通知事件。 */
    public static final class ClusterShuttingDown implements ClusterDomainEvent {
        /** 单例实例。 */
        public static final ClusterShuttingDown INSTANCE = new ClusterShuttingDown();

        private ClusterShuttingDown() {
        }

        @Override
        public String toString() {
            return "ClusterShuttingDown";
        }
    }

    /** 跨数据中心场景下某数据中心变得不可达事件。 */
    public record UnreachableDataCenter(String dataCenter) implements ClusterDomainEvent {
    }

    /** 跨数据中心场景下某数据中心恢复可达事件。 */
    public record ReachableDataCenter(String dataCenter) implements ClusterDomainEvent {
    }

    /** 当前集群 Gossip 内部统计信息事件。 */
    public record CurrentInternalStats(GossipStats gossipStats, VectorClockStats vclockStats)
            implements ClusterDomainEvent {
    }

    /** INTERNAL API：当前 Gossip 版本收敛状态与已见节点变更事件。 */
    @InternalApi
    public record SeenChanged(boolean convergence, Set<Address> seenBy) implements ClusterDomainEvent {
        public SeenChanged {
            seenBy = Set.copyOf(Objects.requireNonNull(seenBy, "seenBy"));
        }
    }

    /** INTERNAL API：可达性表变更事件。 */
    @InternalApi
    public record ReachabilityChanged(Reachability reachability) implements ClusterDomainEvent {
    }

    /** INTERNAL API：已移除成员墓碑集合变更事件。 */
    @InternalApi
    public record MemberTombstonesChanged(Set<UniqueAddress> tombstones) implements ClusterDomainEvent {
        public MemberTombstonesChanged {
            tombstones = Set.copyOf(Objects.requireNonNull(tombstones, "tombstones"));
        }
    }

    /** INTERNAL API：计算新旧成员状态之间新增不可达成员事件。 */
    @InternalApi
    public static List<UnreachableMember> diffUnreachable(MembershipState oldState, MembershipState newState) {
        if (newState == oldState) {
            return List.of();
        }
        Gossip newGossip = newState.latestGossip();
        Set<UniqueAddress> oldUnreachable = oldState.dcReachabilityNoOutsideNodes().allUnreachableOrTerminated();
        List<UnreachableMember> events = new ArrayList<>();
        for (UniqueAddress node : newState.dcReachabilityNoOutsideNodes().allUnreachableOrTerminated()) {
            if (!oldUnreachable.contains(node) && !node.equals(newState.selfUniqueAddress())) {
                events.add(new UnreachableMember(newGossip.member(node)));
            }
        }
        return events;
    }

    /** INTERNAL API：计算新旧成员状态之间恢复可达成员事件。 */
    @InternalApi
    public static List<ReachableMember> diffReachable(MembershipState oldState, MembershipState newState) {
        if (newState == oldState) {
            return List.of();
        }
        Gossip newGossip = newState.latestGossip();
        Reachability newReach = newState.dcReachabilityNoOutsideNodes();
        List<ReachableMember> events = new ArrayList<>();
        for (UniqueAddress node : oldState.dcReachabilityNoOutsideNodes().allUnreachable()) {
            if (newGossip.hasMember(node) && newReach.isReachable(node)
                    && !node.equals(newState.selfUniqueAddress())) {
                events.add(new ReachableMember(newGossip.member(node)));
            }
        }
        return events;
    }

    /** INTERNAL API：判断从本节点视角看目标数据中心是否完全可达。 */
    @InternalApi
    public static boolean isDataCenterReachable(MembershipState state, String otherDc) {
        Set<UniqueAddress> unrelatedDcNodes = new HashSet<>();
        for (Member m : state.latestGossip().members()) {
            if (!m.dataCenter().equals(otherDc) && !m.dataCenter().equals(state.selfDc())) {
                unrelatedDcNodes.add(m.uniqueAddress());
            }
        }
        Reachability reachabilityForOtherDc = state.dcReachabilityWithoutObservationsWithin().remove(unrelatedDcNodes);
        return reachabilityForOtherDc.allUnreachable().isEmpty();
    }

    /** INTERNAL API：计算新旧成员状态之间变为不可达的数据中心事件。 */
    @InternalApi
    public static List<UnreachableDataCenter> diffUnreachableDataCenter(
            MembershipState oldState, MembershipState newState) {
        if (newState == oldState) {
            return List.of();
        }
        Set<String> otherDcs = new HashSet<>(oldState.latestGossip().allDataCenters());
        otherDcs.addAll(newState.latestGossip().allDataCenters());
        otherDcs.remove(newState.selfDc());
        List<UnreachableDataCenter> events = new ArrayList<>();
        for (String dc : otherDcs) {
            if (isDataCenterReachable(oldState, dc) && !isDataCenterReachable(newState, dc)) {
                events.add(new UnreachableDataCenter(dc));
            }
        }
        return events;
    }

    /** INTERNAL API：计算新旧成员状态之间恢复可达的数据中心事件。 */
    @InternalApi
    public static List<ReachableDataCenter> diffReachableDataCenter(
            MembershipState oldState, MembershipState newState) {
        if (newState == oldState) {
            return List.of();
        }
        Set<String> otherDcs = new HashSet<>(oldState.latestGossip().allDataCenters());
        otherDcs.addAll(newState.latestGossip().allDataCenters());
        otherDcs.remove(newState.selfDc());
        List<ReachableDataCenter> events = new ArrayList<>();
        for (String dc : otherDcs) {
            if (!isDataCenterReachable(oldState, dc) && isDataCenterReachable(newState, dc)) {
                events.add(new ReachableDataCenter(dc));
            }
        }
        return events;
    }

    /** INTERNAL API：计算新旧成员状态之间的全部成员生命周期变更事件。 */
    @InternalApi
    public static List<MemberEvent> diffMemberEvents(MembershipState oldState, MembershipState newState) {
        if (newState == oldState) {
            return List.of();
        }
        Gossip oldGossip = oldState.latestGossip();
        Gossip newGossip = newState.latestGossip();
        List<MemberEvent> events = new ArrayList<>();

        for (Member oldMember : oldGossip.members()) {
            if (!newGossip.hasMember(oldMember.uniqueAddress())) {
                Member removed = oldMember.status() == MemberStatus.Removed
                        ? oldMember
                        : oldMember.copy(MemberStatus.Removed);
                events.add(new MemberRemoved(removed, oldMember.status()));
            }
        }

        for (Member newMember : newGossip.members()) {
            Member oldMember = oldGossip.hasMember(newMember.uniqueAddress())
                    ? oldGossip.member(newMember.uniqueAddress())
                    : null;
            if (oldMember == null
                    || oldMember.status() != newMember.status()
                    || oldMember.upNumber() != newMember.upNumber()) {
                MemberEvent ev = toMemberEvent(newMember);
                if (ev != null) {
                    events.add(ev);
                }
            }
        }
        return events;
    }

    private static MemberEvent toMemberEvent(Member m) {
        return switch (m.status()) {
            case Joining -> new MemberJoined(m);
            case WeaklyUp -> new MemberWeaklyUp(m);
            case Up -> new MemberUp(m);
            case Leaving -> new MemberLeft(m);
            case Exiting -> new MemberExited(m);
            case Down -> new MemberDowned(m);
            case PreparingForShutdown -> new MemberPreparingForShutdown(m);
            case ReadyForShutdown -> new MemberReadyForShutdown(m);
            case Removed -> null;
        };
    }

    /** INTERNAL API：计算 Leader 变更事件。 */
    @InternalApi
    public static List<LeaderChanged> diffLeader(MembershipState oldState, MembershipState newState) {
        Optional<UniqueAddress> oldLeader = oldState.leader();
        Optional<UniqueAddress> newLeader = newState.leader();
        if (!newLeader.equals(oldLeader)) {
            return List.of(new LeaderChanged(newLeader.map(UniqueAddress::address)));
        }
        return List.of();
    }

    /** INTERNAL API：计算各角色 Leader 变更事件。 */
    @InternalApi
    public static List<RoleLeaderChanged> diffRolesLeader(MembershipState oldState, MembershipState newState) {
        Set<String> allRoles = new HashSet<>(oldState.latestGossip().allRoles());
        allRoles.addAll(newState.latestGossip().allRoles());
        List<RoleLeaderChanged> events = new ArrayList<>();
        for (String role : allRoles) {
            Optional<UniqueAddress> oldLeader = oldState.roleLeader(role);
            Optional<UniqueAddress> newLeader = newState.roleLeader(role);
            if (!newLeader.equals(oldLeader)) {
                events.add(new RoleLeaderChanged(role, newLeader.map(UniqueAddress::address)));
            }
        }
        return events;
    }

    /** INTERNAL API：计算 {@code SeenChanged} 事件。 */
    @InternalApi
    public static List<SeenChanged> diffSeen(MembershipState oldState, MembershipState newState) {
        if (oldState == newState) {
            return List.of();
        }
        boolean oldConv = oldState.convergence(Set.of());
        boolean newConv = newState.convergence(Set.of());
        Set<UniqueAddress> oldSeen = oldState.latestGossip().seenBy();
        Set<UniqueAddress> newSeen = newState.latestGossip().seenBy();
        if (newConv != oldConv || !newSeen.equals(oldSeen)) {
            Set<Address> addrs = new HashSet<>();
            for (UniqueAddress ua : newSeen) {
                addrs.add(ua.address());
            }
            return List.of(new SeenChanged(newConv, addrs));
        }
        return List.of();
    }

    /** INTERNAL API：计算可达性表变更事件。 */
    @InternalApi
    public static List<ReachabilityChanged> diffReachability(MembershipState oldState, MembershipState newState) {
        if (newState.overview().reachability() == oldState.overview().reachability()) {
            return List.of();
        }
        return List.of(new ReachabilityChanged(newState.overview().reachability()));
    }

    /** INTERNAL API：计算墓碑集合变更事件。 */
    @InternalApi
    public static List<MemberTombstonesChanged> diffTombstones(MembershipState oldState, MembershipState newState) {
        if (newState.latestGossip().tombstones().equals(oldState.latestGossip().tombstones())) {
            return List.of();
        }
        return List.of(new MemberTombstonesChanged(newState.latestGossip().tombstones().keySet()));
    }

    /** INTERNAL API：按固定顺序计算并发布新旧 {@link MembershipState} 之间的全部领域差异事件。 */
    @InternalApi
    public static void publishDiff(
            MembershipState oldState, MembershipState newState, Consumer<ClusterDomainEvent> pub) {
        diffTombstones(oldState, newState).forEach(pub);
        diffMemberEvents(oldState, newState).forEach(pub);
        diffUnreachable(oldState, newState).forEach(pub);
        diffReachable(oldState, newState).forEach(pub);
        diffUnreachableDataCenter(oldState, newState).forEach(pub);
        diffReachableDataCenter(oldState, newState).forEach(pub);
        diffLeader(oldState, newState).forEach(pub);
        diffRolesLeader(oldState, newState).forEach(pub);
        diffSeen(oldState, newState).forEach(pub);
        diffReachability(oldState, newState).forEach(pub);
    }
}
