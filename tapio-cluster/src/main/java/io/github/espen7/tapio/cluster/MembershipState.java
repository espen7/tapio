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

import io.github.espen7.tapio.annotation.InternalApi;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * INTERNAL API：封装 {@link Gossip} 视图及当前数据中心的收敛、可达性与 Leader/目标选择计算逻辑。
 */
@InternalApi
public final class MembershipState {
    private static final Set<MemberStatus> LEADER_MEMBER_STATUS = EnumSet.of(
            MemberStatus.Up, MemberStatus.Leaving,
            MemberStatus.PreparingForShutdown, MemberStatus.ReadyForShutdown);
    private static final Set<MemberStatus> CONVERGENCE_MEMBER_STATUS = EnumSet.of(
            MemberStatus.Up, MemberStatus.Leaving,
            MemberStatus.PreparingForShutdown, MemberStatus.ReadyForShutdown);

    /** 收敛检查可忽略的不可达成员状态。 */
    public static final Set<MemberStatus> CONVERGENCE_SKIP_UNREACHABLE_WITH_MEMBER_STATUS =
            EnumSet.of(MemberStatus.Down, MemberStatus.Exiting);

    /** 不可达时应由 Leader 移除的成员状态。 */
    public static final Set<MemberStatus> REMOVE_UNREACHABLE_WITH_MEMBER_STATUS =
            EnumSet.of(MemberStatus.Down, MemberStatus.Exiting);

    /** 允许转为 {@link MemberStatus#PreparingForShutdown} 的源状态集合。 */
    public static final Set<MemberStatus> ALLOWED_TO_PREPARE_TO_SHUTDOWN = EnumSet.of(MemberStatus.Up);

    /** 标识全集群正处于准备关闭流程的状态集合。 */
    public static final Set<MemberStatus> PREPARE_FOR_SHUTDOWN_STATES =
            EnumSet.of(MemberStatus.PreparingForShutdown, MemberStatus.ReadyForShutdown);

    private final Gossip latestGossip;
    private final UniqueAddress selfUniqueAddress;
    private final String selfDc;
    private final int crossDcConnections;

    private transient Reachability cachedDcReachability;
    private transient Reachability cachedDcReachabilityExcludingDownedObservers;
    private transient Reachability cachedDcReachabilityNoOutsideNodes;

    /**
     * 构造不可变 {@link MembershipState} 视图。
     */
    public MembershipState(
            Gossip latestGossip,
            UniqueAddress selfUniqueAddress,
            String selfDc,
            int crossDcConnections) {
        this.latestGossip = Objects.requireNonNull(latestGossip, "latestGossip");
        this.selfUniqueAddress = Objects.requireNonNull(selfUniqueAddress, "selfUniqueAddress");
        this.selfDc = Objects.requireNonNull(selfDc, "selfDc");
        this.crossDcConnections = crossDcConnections;
    }

    public Gossip latestGossip() {
        return latestGossip;
    }

    public UniqueAddress selfUniqueAddress() {
        return selfUniqueAddress;
    }

    public String selfDc() {
        return selfDc;
    }

    public int crossDcConnections() {
        return crossDcConnections;
    }

    public Member selfMember() {
        return latestGossip.member(selfUniqueAddress);
    }

    public NavigableSet<Member> members() {
        return latestGossip.members();
    }

    public GossipOverview overview() {
        return latestGossip.overview();
    }

    public MembershipState copy(Gossip nextGossip) {
        return new MembershipState(nextGossip, selfUniqueAddress, selfDc, crossDcConnections);
    }

    public MembershipState seen() {
        return copy(latestGossip.seen(selfUniqueAddress));
    }

    /**
     * 判断当前数据中心是否已达到 Gossip 收敛（兼容单数据中心与次级数据中心首次收敛约束）。
     *
     * @param exitingConfirmed 已确认完成退出任务的节点集合
     * @return 若已收敛则返回 {@code true}
     */
    public boolean convergence(Set<UniqueAddress> exitingConfirmed) {
        boolean firstMemberInDc = true;
        for (Member m : members()) {
            if (m.dataCenter().equals(selfDc) && CONVERGENCE_MEMBER_STATUS.contains(m.status())) {
                firstMemberInDc = false;
                break;
            }
        }

        boolean memberHinderingConvergenceExists = false;
        for (Member m : members()) {
            if (!(firstMemberInDc || m.dataCenter().equals(selfDc))) {
                continue;
            }
            boolean matchStatus = CONVERGENCE_MEMBER_STATUS.contains(m.status())
                    || (firstMemberInDc && (m.status() == MemberStatus.Joining || m.status() == MemberStatus.WeaklyUp));
            if (matchStatus
                    && !(latestGossip.seenByNode(m.uniqueAddress())
                            || exitingConfirmed.contains(m.uniqueAddress()))) {
                memberHinderingConvergenceExists = true;
                break;
            }
        }

        boolean allUnreachablesCanBeIgnored = true;
        for (UniqueAddress node : dcReachabilityExcludingDownedObservers().allUnreachableOrTerminated()) {
            if (!node.equals(selfUniqueAddress) && !exitingConfirmed.contains(node)) {
                Member m = latestGossip.member(node);
                if (!CONVERGENCE_SKIP_UNREACHABLE_WITH_MEMBER_STATUS.contains(m.status())) {
                    allUnreachablesCanBeIgnored = false;
                    break;
                }
            }
        }

        return allUnreachablesCanBeIgnored && !memberHinderingConvergenceExists;
    }

    /** 返回仅保留本数据中心观察者记录的可达性表。 */
    public Reachability dcReachability() {
        if (cachedDcReachability == null) {
            Set<UniqueAddress> outsideObs = new HashSet<>();
            for (Member m : members()) {
                if (!m.dataCenter().equals(selfDc)) {
                    outsideObs.add(m.uniqueAddress());
                }
            }
            cachedDcReachability = outsideObs.isEmpty()
                    ? overview().reachability()
                    : overview().reachability().removeObservers(outsideObs);
        }
        return cachedDcReachability;
    }

    /** 返回仅保留本数据中心观察者观察外部数据中心成员的可达性表。 */
    public Reachability dcReachabilityWithoutObservationsWithin() {
        return dcReachability().filterRecords(r -> !latestGossip.member(r.subject()).dataCenter().equals(selfDc));
    }

    /** 返回排除了非本数据中心及已 Down 观察者、并排除外部被观察节点后的可达性表。 */
    public Reachability dcReachabilityExcludingDownedObservers() {
        if (cachedDcReachabilityExcludingDownedObservers == null) {
            Set<UniqueAddress> observersToExclude = new HashSet<>();
            Set<UniqueAddress> outsideNodes = new HashSet<>();
            for (Member m : members()) {
                boolean outside = !m.dataCenter().equals(selfDc);
                if (m.status() == MemberStatus.Down || outside) {
                    observersToExclude.add(m.uniqueAddress());
                }
                if (outside) {
                    outsideNodes.add(m.uniqueAddress());
                }
            }
            Reachability r = overview().reachability();
            if (!observersToExclude.isEmpty()) {
                r = r.removeObservers(observersToExclude);
            }
            if (!outsideNodes.isEmpty()) {
                r = r.remove(outsideNodes);
            }
            cachedDcReachabilityExcludingDownedObservers = r;
        }
        return cachedDcReachabilityExcludingDownedObservers;
    }

    /** 返回排除了外部数据中心节点的可达性表。 */
    public Reachability dcReachabilityNoOutsideNodes() {
        if (cachedDcReachabilityNoOutsideNodes == null) {
            Set<UniqueAddress> outsideNodes = new HashSet<>();
            for (Member m : members()) {
                if (!m.dataCenter().equals(selfDc)) {
                    outsideNodes.add(m.uniqueAddress());
                }
            }
            cachedDcReachabilityNoOutsideNodes = outsideNodes.isEmpty()
                    ? overview().reachability()
                    : overview().reachability().remove(outsideNodes);
        }
        return cachedDcReachabilityNoOutsideNodes;
    }

    /** 返回每个数据中心按加入顺序排在最前的至多 {@code crossDcConnections} 个成员。 */
    public Map<String, NavigableSet<Member>> ageSortedTopOldestMembersPerDc() {
        Map<String, NavigableSet<Member>> result = new HashMap<>();
        for (Member member : members()) {
            String dc = member.dataCenter();
            TreeSet<Member> set = (TreeSet<Member>) result.computeIfAbsent(
                    dc, ignored -> new TreeSet<>(Member.AGE_ORDERING));
            if (set.size() < crossDcConnections) {
                set.add(member);
            } else if (!set.isEmpty() && member.isOlderThan(set.last())) {
                set.add(member);
                set.pollLast();
            }
        }
        return result;
    }

    /** 判断从当前数据中心视角排除已 Down 观察者后，目标成员是否可达。 */
    public boolean isReachableExcludingDownedObservers(UniqueAddress toAddress) {
        if (!latestGossip.hasMember(toAddress)) {
            return false;
        }
        Member to = latestGossip.member(toAddress);
        if (selfDc.equals(to.dataCenter())) {
            return dcReachabilityExcludingDownedObservers().isReachable(toAddress);
        }
        return latestGossip.reachabilityExcludingDownedObservers().isReachable(toAddress);
    }

    /** 返回所属本数据中心的成员集合。 */
    public NavigableSet<Member> dcMembers() {
        if (!latestGossip.isMultiDc()) {
            return members();
        }
        TreeSet<Member> filtered = new TreeSet<>(Member.ORDERING);
        for (Member m : members()) {
            if (m.dataCenter().equals(selfDc)) {
                filtered.add(m);
            }
        }
        return Collections.unmodifiableNavigableSet(filtered);
    }

    public boolean isLeader(UniqueAddress node) {
        return leader().map(node::equals).orElse(false);
    }

    public Optional<UniqueAddress> leader() {
        return leaderOf(members());
    }

    public Optional<UniqueAddress> roleLeader(String role) {
        TreeSet<Member> roleMembers = new TreeSet<>(Member.ORDERING);
        for (Member m : members()) {
            if (m.hasRole(role)) {
                roleMembers.add(m);
            }
        }
        return leaderOf(roleMembers);
    }

    public Optional<UniqueAddress> leaderOf(NavigableSet<Member> mbrs) {
        Reachability reachability = dcReachabilityExcludingDownedObservers();
        boolean allReachable = reachability.isAllReachable();
        List<Member> reachableMembersInDc = new ArrayList<>();
        for (Member m : mbrs) {
            if (m.dataCenter().equals(selfDc) && m.status() != MemberStatus.Down) {
                if (allReachable || reachability.isReachable(m.uniqueAddress())
                        || m.uniqueAddress().equals(selfUniqueAddress)) {
                    reachableMembersInDc.add(m);
                }
            }
        }
        if (reachableMembersInDc.isEmpty()) {
            return Optional.empty();
        }
        for (Member m : reachableMembersInDc) {
            if (LEADER_MEMBER_STATUS.contains(m.status())) {
                return Optional.of(m.uniqueAddress());
            }
        }
        return Optional.of(Collections.min(reachableMembersInDc, Member.LEADER_STATUS_ORDERING).uniqueAddress());
    }

    public boolean isInSameDc(UniqueAddress node) {
        return node.equals(selfUniqueAddress) || latestGossip.member(node).dataCenter().equals(selfDc);
    }

    /**
     * INTERNAL API：判断是否需要启动 Gossip 加速 tick（与上游 {@code MembershipState.isGossipSpeedupNeeded} 对齐）。
     */
    @InternalApi
    public boolean isGossipSpeedupNeeded() {
        if (latestGossip.members().size() <= 1) {
            return false;
        }
        if (latestGossip.isMultiDc()) {
            boolean hasLocalDown = false;
            int localMembers = 0;
            int localSeen = 0;
            boolean hasLocalConvergenceMember = false;
            for (Member m : latestGossip.members()) {
                if (m.dataCenter().equals(selfDc)) {
                    if (m.status() == MemberStatus.Down) {
                        hasLocalDown = true;
                        break;
                    }
                    localMembers++;
                    if (latestGossip.seenByNode(m.uniqueAddress())) {
                        localSeen++;
                    }
                    if (CONVERGENCE_MEMBER_STATUS.contains(m.status())) {
                        hasLocalConvergenceMember = true;
                    }
                }
            }
            if (hasLocalDown) {
                return true;
            }
            if (hasLocalConvergenceMember) {
                return localSeen * 2 < localMembers;
            }
            return latestGossip.seenBy().size() * 2 < latestGossip.members().size();
        }
        for (Member m : latestGossip.members()) {
            if (m.status() == MemberStatus.Down) {
                return true;
            }
        }
        return latestGossip.seenBy().size() * 2 < latestGossip.members().size();
    }

    /** 判断指定节点是否为合法 Gossip 推送目标（非本机且从本机视角可达）。 */
    public boolean validNodeForGossip(UniqueAddress node) {
        return !node.equals(selfUniqueAddress)
                && overview().reachability().isReachable(selfUniqueAddress, node);
    }

    /** 返回本数据中心最年轻（upNumber 最大，未分配视作 0）的成员。 */
    public Member youngestMember() {
        NavigableSet<Member> mbrs = dcMembers();
        if (mbrs.isEmpty()) {
            throw new IllegalArgumentException("No youngest when no members");
        }
        Member best = null;
        int bestUp = Integer.MIN_VALUE;
        for (Member m : mbrs) {
            int up = m.upNumber() == Integer.MAX_VALUE ? 0 : m.upNumber();
            if (best == null || up >= bestUp) {
                best = m;
                bestUp = up;
            }
        }
        return best;
    }

    /**
     * 当存在 {@link MemberStatus#Exiting} 成员时，选取每个相关角色及全局最老的两个同 DC 成员加速广播。
     *
     * @param exitingMembers 新进入 Exiting 状态的成员集合
     * @return 目标成员集合
     */
    public Set<Member> gossipTargetsForExitingMembers(Set<Member> exitingMembers) {
        if (exitingMembers.isEmpty()) {
            return Set.of();
        }
        Set<String> roles = new HashSet<>();
        for (Member em : exitingMembers) {
            for (String role : em.roles()) {
                if (!role.startsWith(ClusterSettings.DcRolePrefix)) {
                    roles.add(role);
                }
            }
        }
        List<Member> membersSortedByAge = new ArrayList<>();
        for (Member m : members()) {
            if (m.dataCenter().equals(selfDc)) {
                membersSortedByAge.add(m);
            }
        }
        membersSortedByAge.sort(Member.AGE_ORDERING);

        Set<Member> targets = new LinkedHashSet<>();
        if (!membersSortedByAge.isEmpty()) {
            targets.add(membersSortedByAge.get(0));
            if (membersSortedByAge.size() > 1) {
                targets.add(membersSortedByAge.get(1));
            }
            for (String role : roles) {
                Member first = null;
                for (Member m : membersSortedByAge) {
                    if (m.hasRole(role)) {
                        first = m;
                        break;
                    }
                }
                if (first != null) {
                    targets.add(first);
                    for (Member m : membersSortedByAge) {
                        if (!m.equals(first) && m.hasRole(role)) {
                            targets.add(m);
                            break;
                        }
                    }
                }
            }
        }
        return targets;
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof MembershipState other
                && crossDcConnections == other.crossDcConnections
                && latestGossip.equals(other.latestGossip)
                && selfUniqueAddress.equals(other.selfUniqueAddress)
                && selfDc.equals(other.selfDc);
    }

    @Override
    public int hashCode() {
        return Objects.hash(latestGossip, selfUniqueAddress, selfDc, crossDcConnections);
    }
}
