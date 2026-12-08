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
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * INTERNAL API：根据视图差异概率与跨数据中心策略选取 Gossip 对端节点。
 */
@InternalApi
public class GossipTargetSelector {
    private final double gossipDifferentViewProbability;
    private final int reduceGossipDifferentViewProbability;
    private final double crossDcGossipProbability;

    /**
     * 构造 Gossip 目标选择器（使用默认不同视图概率 {@code 0.8}）。
     *
     * @param reduceGossipDifferentViewProbability 大规模集群下衰减阈值
     * @param crossDcGossipProbability 跨数据中心扩散概率
     */
    public GossipTargetSelector(
            int reduceGossipDifferentViewProbability,
            double crossDcGossipProbability) {
        this(0.8, reduceGossipDifferentViewProbability, crossDcGossipProbability);
    }

    /**
     * 构造 Gossip 目标选择器。
     */
    public GossipTargetSelector(
            double gossipDifferentViewProbability,
            int reduceGossipDifferentViewProbability,
            double crossDcGossipProbability) {
        this.gossipDifferentViewProbability = gossipDifferentViewProbability;
        this.reduceGossipDifferentViewProbability = reduceGossipDifferentViewProbability;
        this.crossDcGossipProbability = crossDcGossipProbability;
    }

    /** 随机选取一个本轮 Gossip 目标节点。 */
    public final Optional<UniqueAddress> gossipTarget(MembershipState state) {
        return selectRandomNode(gossipTargets(state));
    }

    /** 计算本轮候选 Gossip 目标节点列表。 */
    public final List<UniqueAddress> gossipTargets(MembershipState state) {
        if (state.latestGossip().isMultiDc()) {
            return multiDcGossipTargets(state);
        }
        return localDcGossipTargets(state);
    }

    /** 随机选取至多 {@code n} 个节点用于快速全量 Gossip（如离开或 Down 扩散）。 */
    public List<UniqueAddress> randomNodesForFullGossip(MembershipState state, int n) {
        if (state.latestGossip().isMultiDc()) {
            Map<String, NavigableSet<Member>> topByDc = state.ageSortedTopOldestMembersPerDc();
            NavigableSet<Member> selfDcTop = topByDc.get(state.selfDc());
            if (selfDcTop != null && selfDcTop.contains(state.selfMember())) {
                List<UniqueAddress> randomLocalNodes = new ArrayList<>();
                for (Member m : state.members()) {
                    if (m.dataCenter().equals(state.selfDc()) && state.validNodeForGossip(m.uniqueAddress())) {
                        randomLocalNodes.add(m.uniqueAddress());
                    }
                }
                Collections.shuffle(randomLocalNodes);

                List<String> otherDcs = new ArrayList<>(topByDc.keySet());
                otherDcs.remove(state.selfDc());
                Collections.shuffle(otherDcs);

                UniqueAddress crossNode = null;
                for (String dc : otherDcs) {
                    for (Member m : topByDc.get(dc)) {
                        if (state.validNodeForGossip(m.uniqueAddress())) {
                            crossNode = m.uniqueAddress();
                            break;
                        }
                    }
                    if (crossNode != null) {
                        break;
                    }
                }
                if (crossNode != null) {
                    int localCount = Math.min(Math.max(0, n - 1), randomLocalNodes.size());
                    List<UniqueAddress> res = new ArrayList<>(localCount + 1);
                    res.addAll(randomLocalNodes.subList(0, localCount));
                    res.add(crossNode);
                    return res;
                }
                return List.copyOf(randomLocalNodes.subList(0, Math.min(n, randomLocalNodes.size())));
            }
        }

        List<UniqueAddress> selected = new ArrayList<>();
        for (Member m : state.members()) {
            if (m.dataCenter().equals(state.selfDc()) && state.validNodeForGossip(m.uniqueAddress())) {
                selected.add(m.uniqueAddress());
            }
        }
        if (selected.size() <= n) {
            return selected;
        }
        Collections.shuffle(selected);
        return List.copyOf(selected.subList(0, n));
    }

    protected List<UniqueAddress> localDcGossipTargets(MembershipState state) {
        Gossip latestGossip = state.latestGossip();
        List<UniqueAddress> firstSelection = new ArrayList<>();
        if (preferNodesWithDifferentView(state)) {
            for (Member m : latestGossip.members()) {
                if (m.dataCenter().equals(state.selfDc())
                        && !latestGossip.seenByNode(m.uniqueAddress())
                        && state.validNodeForGossip(m.uniqueAddress())) {
                    firstSelection.add(m.uniqueAddress());
                }
            }
        }
        if (!firstSelection.isEmpty()) {
            return firstSelection;
        }
        List<UniqueAddress> fallback = new ArrayList<>();
        for (Member m : latestGossip.members()) {
            if (m.dataCenter().equals(state.selfDc()) && state.validNodeForGossip(m.uniqueAddress())) {
                fallback.add(m.uniqueAddress());
            }
        }
        return fallback;
    }

    protected List<UniqueAddress> multiDcGossipTargets(MembershipState state) {
        if (selectDcLocalNodes(state)) {
            return localDcGossipTargets(state);
        }
        Map<String, NavigableSet<Member>> nodesPerDc = state.ageSortedTopOldestMembersPerDc();
        NavigableSet<Member> selfTop = nodesPerDc.get(state.selfDc());
        if (selfTop == null || !selfTop.contains(state.selfMember())) {
            return localDcGossipTargets(state);
        }
        List<String> otherDcs = new ArrayList<>(nodesPerDc.keySet());
        otherDcs.remove(state.selfDc());
        Collections.shuffle(otherDcs);
        for (String dc : otherDcs) {
            List<UniqueAddress> validNodes = new ArrayList<>();
            for (Member m : nodesPerDc.get(dc)) {
                if (state.validNodeForGossip(m.uniqueAddress())) {
                    validNodes.add(m.uniqueAddress());
                }
            }
            if (!validNodes.isEmpty()) {
                return validNodes;
            }
        }
        return localDcGossipTargets(state);
    }

    protected double adjustedGossipDifferentViewProbability(int clusterSize) {
        int low = reduceGossipDifferentViewProbability;
        int high = low * 3;
        if (clusterSize <= low) {
            return gossipDifferentViewProbability;
        }
        double minP = gossipDifferentViewProbability / 10.0;
        if (clusterSize >= high) {
            return minP;
        }
        double k = (minP - gossipDifferentViewProbability) / (high - low);
        return gossipDifferentViewProbability + (clusterSize - low) * k;
    }

    protected boolean selectDcLocalNodes(MembershipState state) {
        int localMembers = state.dcMembers().size();
        double probability = localMembers > 4
                ? crossDcGossipProbability
                : Math.max((5 - localMembers) * 0.25, crossDcGossipProbability);
        return ThreadLocalRandom.current().nextDouble() > probability;
    }

    protected boolean preferNodesWithDifferentView(MembershipState state) {
        return ThreadLocalRandom.current().nextDouble()
                < adjustedGossipDifferentViewProbability(state.latestGossip().members().size());
    }

    protected Optional<UniqueAddress> selectRandomNode(List<UniqueAddress> nodes) {
        if (nodes.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(nodes.get(ThreadLocalRandom.current().nextInt(nodes.size())));
    }
}
