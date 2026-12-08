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

import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.ReceiveTimeout;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.UniqueAddress;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * INTERNAL API：分布式读/写聚合器 Actor 的公共基类，负责主从节点划分与超时/二级扩散调度。
 */
@InternalApi
public abstract class ReadWriteAggregator extends AbstractLoggingActor {

    /** 触发向次级副本节点补发读/写请求的内部定时消息。 */
    protected enum SendToSecondary {
        INSTANCE
    }

    /** 最多选取的次级副本节点数上限。 */
    protected static final int MAX_SECONDARY_NODES = 10;

    /** 主/次级目标节点划分结果。 */
    protected record NodesPartition(List<UniqueAddress> primary, List<UniqueAddress> secondary) {
    }

    /**
     * 计算多数派（加额外节点数与最小下限）所需副本数量，上限为 {@code numberOfNodes}。
     *
     * @param minCap 最小下限
     * @param numberOfNodes 集群当前副本总数（含本机）
     * @param additional 额外增加的副本数
     * @return 目标响应节点数
     */
    public static int calculateMajority(int minCap, int numberOfNodes, int additional) {
        int majority = numberOfNodes / 2 + 1;
        return Math.min(numberOfNodes, Math.max(majority + additional, minCap));
    }

    private final Cancellable sendToSecondarySchedule;
    private final Cancellable timeoutSchedule;

    /** 尚未收到响应的目标节点地址集合。 */
    protected final Set<Address> remaining = new HashSet<>();

    /**
     * 构造读写聚合器基类并启动二级补发与超时定时器。
     *
     * @param timeout 一致性超时时长
     * @param nodes 候选目标节点列表（不含本机）
     */
    protected ReadWriteAggregator(Duration timeout, List<UniqueAddress> nodes) {
        for (UniqueAddress node : nodes) {
            this.remaining.add(node.address());
        }
        Duration secondaryDelay = timeout.dividedBy(5);
        this.sendToSecondarySchedule = getContext().system().scheduler().scheduleOnce(
                secondaryDelay,
                getSelf(),
                SendToSecondary.INSTANCE,
                getContext().dispatcher(),
                getSelf());
        this.timeoutSchedule = getContext().system().scheduler().scheduleOnce(
                timeout,
                getSelf(),
                new ReceiveTimeout(timeout),
                getContext().dispatcher(),
                getSelf());
    }

    /** 返回本聚合操作超时时间。 */
    protected abstract Duration timeout();

    /** 返回候选远端副本节点列表（不含本机）。 */
    protected abstract List<UniqueAddress> nodes();

    /** 返回当前标记为不可达的节点集合。 */
    protected abstract Set<UniqueAddress> unreachable();

    /** 返回选取节点时是否需要随机打散。 */
    protected abstract boolean shuffle();

    /** 返回满足一致性条件时允许剩余未响应节点数的最大阈值。 */
    protected abstract int doneWhenRemainingSize();

    /** 返回当前仍可达的候选远端副本节点列表。 */
    protected List<UniqueAddress> reachableNodes() {
        Set<UniqueAddress> unreach = unreachable();
        List<UniqueAddress> all = nodes();
        List<UniqueAddress> result = new ArrayList<>(all.size());
        for (UniqueAddress ua : all) {
            if (!unreach.contains(ua)) {
                result.add(ua);
            }
        }
        return result;
    }

    /**
     * 按可达优先（及可选打散策略）将候选节点划分为主节点组与次级节点组。
     *
     * @return 主/次级节点分组
     */
    protected NodesPartition primaryAndSecondaryNodes() {
        List<UniqueAddress> all = nodes();
        int primarySize = all.size() - doneWhenRemainingSize();
        if (primarySize >= all.size()) {
            return new NodesPartition(all, List.of());
        }
        Set<UniqueAddress> unreach = unreachable();
        List<UniqueAddress> reachable = reachableNodes();
        List<UniqueAddress> unreachableInNodes = new ArrayList<>();
        for (UniqueAddress ua : all) {
            if (unreach.contains(ua)) {
                unreachableInNodes.add(ua);
            }
        }
        if (shuffle()) {
            Collections.shuffle(reachable);
            Collections.shuffle(unreachableInNodes);
        }
        List<UniqueAddress> orderedNodes = new ArrayList<>(all.size());
        orderedNodes.addAll(reachable);
        orderedNodes.addAll(unreachableInNodes);

        int split = Math.max(0, Math.min(primarySize, orderedNodes.size()));
        List<UniqueAddress> primary = List.copyOf(orderedNodes.subList(0, split));
        int secondaryEnd = Math.min(orderedNodes.size(), split + MAX_SECONDARY_NODES);
        List<UniqueAddress> secondary = List.copyOf(orderedNodes.subList(split, secondaryEnd));
        return new NodesPartition(primary, secondary);
    }

    @Override
    public void postStop() throws Exception {
        sendToSecondarySchedule.cancel();
        timeoutSchedule.cancel();
        super.postStop();
    }

    /**
     * 根据远端节点唯一地址构造对端 {@link Replicator} Actor 的 {@link ActorSelection}。
     *
     * @param node 目标节点唯一地址
     * @return 对端 Replicator 选择器
     */
    protected ActorSelection replica(UniqueAddress node) {
        return getContext().actorSelection(getContext().parent().path().toStringWithAddress(node.address()));
    }
}
