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
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * INTERNAL API：首个种子节点专用的加入探测进程。
 * 若在超时前收到其他已成型种子节点的 {@code InitJoinAck}，则加入该集群；
 * 若所有其余种子均返回 {@code InitJoinNack} 或探测超时，则自举初始化新集群。
 */
@InternalApi
public final class FirstSeedNodeProcess extends SeedNodeProcess {

    /** 创建 {@link FirstSeedNodeProcess} 的 {@link Props}。 */
    public static Props props(
            Cluster cluster, List<Address> seedNodes, JoinConfigCompatChecker joinConfigCompatChecker) {
        return Props.create(FirstSeedNodeProcess.class,
                () -> new FirstSeedNodeProcess(cluster, seedNodes, joinConfigCompatChecker));
    }

    private final List<Address> seedNodes;
    private final long deadlineNanos;
    private final Set<Address> remainingSeedNodes;
    private final Cancellable retryTask;

    private FirstSeedNodeProcess(
            Cluster cluster, List<Address> seedNodes, JoinConfigCompatChecker joinConfigCompatChecker) {
        super(cluster, joinConfigCompatChecker);
        if (seedNodes.size() <= 1 || !seedNodes.getFirst().equals(selfAddress)) {
            throw new IllegalArgumentException("Join seed node should not be done");
        }
        this.seedNodes = List.copyOf(seedNodes);
        this.deadlineNanos = System.nanoTime() + cluster.settings().SeedNodeTimeout.toNanos();
        this.remainingSeedNodes = new HashSet<>(seedNodes);
        this.remainingSeedNodes.remove(selfAddress);
        this.retryTask = getContext().system().scheduler().scheduleWithFixedDelay(
                Duration.ofSeconds(1),
                Duration.ofSeconds(1),
                getSelf(),
                InternalClusterAction.JoinSeedNode.INSTANCE,
                getContext().dispatcher(),
                getSelf());
        getSelf().tell(InternalClusterAction.JoinSeedNode.INSTANCE, getSelf());
    }

    @Override
    public void postStop() throws Exception {
        retryTask.cancel();
        super.postStop();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(InternalClusterAction.JoinSeedNode.class, ignored -> onJoinSeedNode())
                .match(InternalClusterAction.InitJoinAck.class, this::onInitJoinAck)
                .match(InternalClusterAction.InitJoinNack.class, this::onInitJoinNack)
                .build();
    }

    private void onJoinSeedNode() {
        if (System.nanoTime() < deadlineNanos) {
            receiveJoinSeedNode(remainingSeedNodes);
        } else {
            log().debug("Couldn't join other seed nodes, will join myself. seed-nodes=[{}]", seedNodes);
            getContext().parent().tell(new ClusterUserAction.JoinTo(selfAddress), getSelf());
            getContext().stop(getSelf());
        }
    }

    private void onInitJoinAck(InternalClusterAction.InitJoinAck ack) {
        switch (ack.configCheck()) {
            case InternalClusterAction.CompatibleConfig cc ->
                    receiveInitJoinAckCompatibleConfig(ack.address(), getSender(), cc, null);
            case InternalClusterAction.UncheckedConfig ignored ->
                    receiveInitJoinAckUncheckedConfig(ack.address(), getSender(), null);
            case InternalClusterAction.IncompatibleConfig ignored ->
                    receiveInitJoinAckIncompatibleConfig(ack.address(), getSender(), null);
            case InternalClusterAction.ConfigCheckUnsupportedByJoiningNode ignored ->
                    receiveInitJoinAckUncheckedConfig(ack.address(), getSender(), null);
        }
    }

    private void onInitJoinNack(InternalClusterAction.InitJoinNack nack) {
        log().info("Received InitJoinNack message from [{}] to [{}]", getSender(), selfAddress);
        remainingSeedNodes.remove(nack.address());
        if (remainingSeedNodes.isEmpty()) {
            getContext().parent().tell(new ClusterUserAction.JoinTo(selfAddress), getSelf());
            getContext().stop(getSelf());
        }
    }
}
