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

import java.io.Serial;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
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

/**
 * INTERNAL API：集群成员环状态快照（受 {@link VectorClock} 版本控制）。
 */
@InternalApi
public final class Gossip implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;

    /** 空 Gossip 状态。 */
    public static final Gossip EMPTY = new Gossip(
            Collections.unmodifiableNavigableSet(new TreeSet<>(Member.ORDERING)),
            GossipOverview.EMPTY,
            VectorClock.EMPTY,
            Map.of());

    private final NavigableSet<Member> members;
    private final GossipOverview overview;
    private final VectorClock version;
    private final Map<UniqueAddress, Long> tombstones;
    private transient volatile Map<UniqueAddress, Member> membersMapCache;
    private transient volatile byte[] seenDigestCache;

    /**
     * 构造不可变 {@link Gossip} 状态。
     *
     * @param members 有序成员集合
     * @param overview Gossip 概览
     * @param version 向量时钟版本
     * @param tombstones 已移除成员墓碑时间戳映射
     */
    public Gossip(
            NavigableSet<Member> members,
            GossipOverview overview,
            VectorClock version,
            Map<UniqueAddress, Long> tombstones) {
        TreeSet<Member> sorted = new TreeSet<>(Member.ORDERING);
        sorted.addAll(Objects.requireNonNull(members, "members"));
        this.members = Collections.unmodifiableNavigableSet(sorted);
        this.overview = Objects.requireNonNull(overview, "overview");
        this.version = Objects.requireNonNull(version, "version");
        this.tombstones = Map.copyOf(Objects.requireNonNull(tombstones, "tombstones"));
    }

    /**
     * 计算节点对应的向量时钟键名。
     *
     * @param node 节点唯一地址
     * @return 向量时钟哈希键
     */
    public static String vclockName(UniqueAddress node) {
        return VectorClock.node(node.address() + "-" + node.longUid());
    }

    public NavigableSet<Member> members() {
        return members;
    }

    public GossipOverview overview() {
        return overview;
    }

    public VectorClock version() {
        return version;
    }

    public Map<UniqueAddress, Long> tombstones() {
        return tombstones;
    }

    /** 返回当前是否仅包含单节点（或为空）。 */
    public boolean isSingletonCluster() {
        return members.size() == 1;
    }

    /** 返回当前成员是否分布在多个数据中心。 */
    public boolean isMultiDc() {
        return allDataCenters().size() > 1;
    }

    /** 返回当前集群所有成员的数据中心名称集合。 */
    public Set<String> allDataCenters() {
        Set<String> dcs = new HashSet<>();
        for (Member m : members) {
            dcs.add(m.dataCenter());
        }
        return Collections.unmodifiableSet(dcs);
    }

    /** 返回已确认当前 Gossip 版本的节点集合。 */
    public Set<UniqueAddress> seenBy() {
        return overview.seen();
    }

    /** 判断指定节点是否已见过当前 Gossip 版本。 */
    public boolean seenByNode(UniqueAddress node) {
        return overview.seen().contains(node);
    }

    /** 返回已排序 {@code seen} 集合的 SHA-1 摘要，用于 {@code GossipStatus} 快速比对。 */
    public byte[] seenDigest() {
        byte[] cached = seenDigestCache;
        if (cached != null) {
            return cached;
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-1");
            List<UniqueAddress> sorted = new ArrayList<>(overview.seen());
            Collections.sort(sorted);
            for (UniqueAddress ua : sorted) {
                md.update(ua.address().toString().getBytes(StandardCharsets.UTF_8));
                long uid = ua.longUid();
                for (int shift = 56; shift >= 0; shift -= 8) {
                    md.update((byte) (uid >>> shift));
                }
            }
            byte[] dig = md.digest();
            seenDigestCache = dig;
            return dig;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 unavailable", e);
        }
    }

    private Map<UniqueAddress, Member> membersMap() {
        Map<UniqueAddress, Member> map = membersMapCache;
        if (map == null) {
            Map<UniqueAddress, Member> built = new HashMap<>();
            for (Member m : members) {
                built.put(m.uniqueAddress(), m);
            }
            map = Collections.unmodifiableMap(built);
            membersMapCache = map;
        }
        return map;
    }

    /** 判断集群中是否包含指定节点。 */
    public boolean hasMember(UniqueAddress node) {
        return membersMap().containsKey(node);
    }

    /** 查找指定节点的 {@link Member}；不存在时返回 {@link Member#removed(UniqueAddress)}。 */
    public Member member(UniqueAddress node) {
        return membersMap().getOrDefault(node, Member.removed(node));
    }

    /** 使用当前节点的向量时钟键递增版本，并重置 {@code seen} 为仅包含当前节点。 */
    public Gossip increment(String nodeHash, UniqueAddress selfUniqueAddress) {
        VectorClock nextClock = version.increment(nodeHash);
        GossipOverview nextOverview = new GossipOverview(Set.of(selfUniqueAddress), overview.reachability());
        return new Gossip(members, nextOverview, nextClock, tombstones);
    }

    /** 仅递增向量时钟版本号（不改动 {@code seen}，由调用方决定 {@code seen}/{@code onlySeen}/{@code clearSeen}）。 */
    public Gossip incrementVersion(String nodeHash) {
        return new Gossip(members, overview, version.increment(nodeHash), tombstones);
    }

    /** 标记指定节点已见过当前 Gossip 版本。 */
    public Gossip seen(UniqueAddress node) {
        if (overview.seen().contains(node) || !hasMember(node)) {
            return this;
        }
        return new Gossip(members, overview.seen(node), version, tombstones);
    }

    /** 将 {@code seen} 重置为仅包含指定节点（若其为有效成员）。 */
    public Gossip onlySeen(UniqueAddress node) {
        Set<UniqueAddress> nextSeen = hasMember(node) ? Set.of(node) : Set.of();
        return new Gossip(members, new GossipOverview(nextSeen, overview.reachability()), version, tombstones);
    }

    /** 清除 {@code seen} 集合。 */
    public Gossip clearSeen() {
        if (overview.seen().isEmpty()) {
            return this;
        }
        return new Gossip(members, new GossipOverview(Set.of(), overview.reachability()), version, tombstones);
    }

    /** 合并另一份 Gossip 的 {@code seen} 集合。 */
    public Gossip mergeSeen(Gossip that) {
        if (this.overview.seen().equals(that.overview.seen())) {
            return this;
        }
        Set<UniqueAddress> merged = new HashSet<>(this.overview.seen());
        merged.addAll(that.overview.seen());
        return new Gossip(members, new GossipOverview(merged, overview.reachability()), version, tombstones);
    }

    /** 返回仅含新成员的 Gossip 更新副本。 */
    public Gossip withMembers(NavigableSet<Member> nextMembers) {
        return new Gossip(nextMembers, overview, version, tombstones);
    }

    /** 返回更新了可达性表的 Gossip 副本。 */
    public Gossip withReachability(Reachability reachability) {
        return new Gossip(members, new GossipOverview(overview.seen(), reachability), version, tombstones);
    }

    /** 返回添加了墓碑记录的 Gossip 副本。 */
    public Gossip withTombstones(Map<UniqueAddress, Long> nextTombstones) {
        return new Gossip(members, overview, version, nextTombstones);
    }

    /** 用更新后的成员集合替换或新增条目（优先按新实例替换同地址成员）。 */
    public Gossip update(Set<Member> changedMembers) {
        if (changedMembers.isEmpty()) {
            return this;
        }
        TreeSet<Member> nextMembers = new TreeSet<>(Member.ORDERING);
        nextMembers.addAll(changedMembers);
        nextMembers.addAll(members);
        return withMembers(nextMembers);
    }

    /** 将指定成员标记为 {@link MemberStatus#Down}，并从 {@code seen} 表中移除该节点。 */
    public Gossip markAsDown(Member member) {
        Member downed = member.status() == MemberStatus.Down ? member : member.copy(MemberStatus.Down);
        TreeSet<Member> nextMembers = new TreeSet<>(Member.ORDERING);
        nextMembers.add(downed);
        nextMembers.addAll(members);
        Set<UniqueAddress> nextSeen = new HashSet<>(overview.seen());
        nextSeen.remove(member.uniqueAddress());
        return new Gossip(nextMembers, new GossipOverview(nextSeen, overview.reachability()), version, tombstones);
    }

    /** 从成员环、{@code seen}、可达性表与向量时钟中移除指定节点集合并记录墓碑时间戳。 */
    public Gossip removeAll(Set<UniqueAddress> removed, long timestampMillis) {
        if (removed.isEmpty()) {
            return this;
        }
        TreeSet<Member> nextMembers = new TreeSet<>(Member.ORDERING);
        for (Member m : members) {
            if (!removed.contains(m.uniqueAddress())) {
                nextMembers.add(m);
            }
        }
        Set<UniqueAddress> nextSeen = new HashSet<>(overview.seen());
        nextSeen.removeAll(removed);
        Reachability nextReach = overview.reachability().remove(removed);
        VectorClock nextVersion = version;
        Map<UniqueAddress, Long> nextTombstones = new HashMap<>(tombstones);
        for (UniqueAddress rem : removed) {
            nextVersion = nextVersion.prune(vclockName(rem));
            nextTombstones.put(rem, timestampMillis);
        }
        return new Gossip(
                nextMembers,
                new GossipOverview(nextSeen, nextReach),
                nextVersion,
                nextTombstones);
    }

    /** 从向量时钟中移除指定节点的时钟键。 */
    public Gossip prune(String vclockNode) {
        VectorClock nextVersion = version.prune(vclockNode);
        if (nextVersion == version) {
            return this;
        }
        return new Gossip(members, overview, nextVersion, tombstones);
    }

    /** 清理早于给定时间戳的过期墓碑条目；若无变化则返回当前实例 {@code this}。 */
    public Gossip pruneTombstones(long removedBeforeMillis) {
        Map<UniqueAddress, Long> kept = null;
        for (Map.Entry<UniqueAddress, Long> e : tombstones.entrySet()) {
            if (e.getValue() < removedBeforeMillis) {
                if (kept == null) {
                    kept = new HashMap<>(tombstones);
                }
                kept.remove(e.getKey());
            }
        }
        if (kept == null) {
            return this;
        }
        return withTombstones(kept);
    }

    /** 判断从观察者节点视角看目标节点是否可达。 */
    public boolean isReachable(UniqueAddress observer, UniqueAddress subject) {
        return overview.reachability().isReachable(observer, subject);
    }

    /** 返回排除已标记为 Down 观察者记录后的可达性表。 */
    public Reachability reachabilityExcludingDownedObservers() {
        Set<UniqueAddress> downed = new HashSet<>();
        for (Member m : members) {
            if (m.status() == MemberStatus.Down) {
                downed.add(m.uniqueAddress());
            }
        }
        return downed.isEmpty() ? overview.reachability() : overview.reachability().removeObservers(downed);
    }

    /**
     * 合并两份冲突或并发的 Gossip 状态。
     *
     * @param that 远端 Gossip
     * @return 合并后的 Gossip
     */
    public Gossip merge(Gossip that) {
        VectorClock.Ordering cmp = this.version.compareTo(that.version);
        if (cmp == VectorClock.Ordering.After) {
            return this;
        }
        if (cmp == VectorClock.Ordering.Before) {
            return that;
        }
        if (cmp == VectorClock.Ordering.Same) {
            Set<UniqueAddress> mergedSeen = new HashSet<>(this.overview.seen());
            mergedSeen.addAll(that.overview.seen());
            Set<UniqueAddress> memberUas = membersMap().keySet();
            mergedSeen.retainAll(memberUas);
            Reachability mergedReach = this.overview.reachability().merge(memberUas, that.overview.reachability());
            return new Gossip(this.members, new GossipOverview(mergedSeen, mergedReach), this.version, this.tombstones);
        }

        Map<UniqueAddress, Long> mergedTombstones = new HashMap<>(this.tombstones);
        for (Map.Entry<UniqueAddress, Long> e : that.tombstones.entrySet()) {
            mergedTombstones.merge(e.getKey(), e.getValue(), Math::max);
        }

        Map<UniqueAddress, Member> mergedMembersMap = new HashMap<>();
        for (Member m : this.members) {
            if (!mergedTombstones.containsKey(m.uniqueAddress())) {
                mergedMembersMap.put(m.uniqueAddress(), m);
            }
        }
        for (Member m : that.members) {
            UniqueAddress ua = m.uniqueAddress();
            if (mergedTombstones.containsKey(ua)) {
                continue;
            }
            Member existing = mergedMembersMap.get(ua);
            if (existing == null) {
                mergedMembersMap.put(ua, m);
            } else {
                mergedMembersMap.put(ua, mergeMemberStatus(existing, m));
            }
        }

        TreeSet<Member> mergedMembers = new TreeSet<>(Member.ORDERING);
        mergedMembers.addAll(mergedMembersMap.values());
        Set<UniqueAddress> allowedUas = mergedMembersMap.keySet();

        Reachability mergedReach = this.overview.reachability().merge(allowedUas, that.overview.reachability());
        VectorClock mergedVersion = this.version.merge(that.version);
        for (UniqueAddress tomb : mergedTombstones.keySet()) {
            mergedVersion = mergedVersion.prune(vclockName(tomb));
        }
        return new Gossip(
                mergedMembers,
                new GossipOverview(Set.of(), mergedReach),
                mergedVersion,
                mergedTombstones);
    }

    private static Member mergeMemberStatus(Member a, Member b) {
        if (a.status() == b.status()) {
            return a.upNumber() <= b.upNumber() ? a : b;
        }
        return statusPriority(a.status()) >= statusPriority(b.status()) ? a : b;
    }

    private static int statusPriority(MemberStatus status) {
        return switch (status) {
            case Removed -> 9;
            case ReadyForShutdown -> 8;
            case Down -> 7;
            case Exiting -> 6;
            case Leaving -> 5;
            case PreparingForShutdown -> 4;
            case Up -> 3;
            case WeaklyUp -> 2;
            case Joining -> 1;
        };
    }

    /**
     * 判断当前数据中心是否已达到 Gossip 收敛（所有可达非 Down 成员均已见过当前版本）。
     *
     * @param selfUniqueAddress 本节点唯一地址
     * @return 已收敛返回 {@code true}
     */
    public boolean convergence(UniqueAddress selfUniqueAddress) {
        Set<UniqueAddress> downed = new HashSet<>();
        boolean hasNonJoining = false;
        for (Member m : members) {
            if (m.status() == MemberStatus.Down) {
                downed.add(m.uniqueAddress());
            } else if (m.status() != MemberStatus.Joining && m.status() != MemberStatus.WeaklyUp) {
                hasNonJoining = true;
            }
        }
        Set<UniqueAddress> unreachable = new HashSet<>();
        for (Reachability.Record r : overview.reachability().records()) {
            if (!downed.contains(r.observer()) && r.status() != Reachability.ReachabilityStatus.Reachable) {
                unreachable.add(r.subject());
            }
        }
        for (Member m : members) {
            if (m.status() == MemberStatus.Down) {
                continue;
            }
            if (unreachable.contains(m.uniqueAddress())) {
                return false;
            }
            if (hasNonJoining && (m.status() == MemberStatus.Joining || m.status() == MemberStatus.WeaklyUp)) {
                continue;
            }
            if (!overview.seen().contains(m.uniqueAddress())) {
                return false;
            }
        }
        return !members.isEmpty();
    }

    /**
     * 返回指定数据中心的 Leader 唯一地址（按 {@link Member#LEADER_STATUS_ORDERING} 选举）。
     *
     * @param dataCenter 数据中心名称
     * @return Leader 唯一地址（若无活跃成员则为空）
     */
    public Optional<UniqueAddress> leaderOf(String dataCenter) {
        Set<UniqueAddress> unreachable = overview.reachability().allUnreachableOrTerminated();
        return members.stream()
                .filter(m -> m.dataCenter().equals(dataCenter))
                .filter(m -> m.status() != MemberStatus.Down && !unreachable.contains(m.uniqueAddress()))
                .min(Member.LEADER_STATUS_ORDERING)
                .map(Member::uniqueAddress);
    }

    /**
     * 返回指定角色在数据中心内的 Leader 唯一地址。
     *
     * @param role 角色名称
     * @param dataCenter 数据中心名称
     * @return 角色 Leader 唯一地址
     */
    public Optional<UniqueAddress> roleLeaderOf(String role, String dataCenter) {
        Set<UniqueAddress> unreachable = overview.reachability().allUnreachableOrTerminated();
        return members.stream()
                .filter(m -> m.dataCenter().equals(dataCenter) && m.hasRole(role))
                .filter(m -> m.status() != MemberStatus.Down && !unreachable.contains(m.uniqueAddress()))
                .min(Member.LEADER_STATUS_ORDERING)
                .map(Member::uniqueAddress);
    }

    /** 返回集群中所有角色集合。 */
    public Set<String> allRoles() {
        Set<String> roles = new HashSet<>();
        for (Member m : members) {
            roles.addAll(m.roles());
        }
        return Collections.unmodifiableSet(roles);
    }

    /** 判断本节点是否为当前数据中心的 Leader。 */
    public boolean isLeader(UniqueAddress selfUniqueAddress, String selfDataCenter) {
        return leaderOf(selfDataCenter).map(selfUniqueAddress::equals).orElse(false);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof Gossip other
                && members.equals(other.members)
                && overview.equals(other.overview)
                && version.equals(other.version)
                && tombstones.equals(other.tombstones);
    }

    @Override
    public int hashCode() {
        return Objects.hash(members, overview, version, tombstones);
    }
}
