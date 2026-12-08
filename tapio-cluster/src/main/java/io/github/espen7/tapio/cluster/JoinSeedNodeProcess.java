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
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.ReceiveTimeout;
import io.github.espen7.tapio.annotation.InternalApi;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * INTERNAL API：非首个种子节点专用的加入探测进程。
 * 周期性向所有其余种子节点发送 {@code InitJoin}，采纳首个返回的 {@code InitJoinAck}，之后进入静默完成态等待超时销毁。
 */
@InternalApi
public final class JoinSeedNodeProcess extends SeedNodeProcess {

    /** 创建 {@link JoinSeedNodeProcess} 的 {@link Props}。 */
    public static Props props(
            Cluster cluster, List<Address> seedNodes, JoinConfigCompatChecker joinConfigCompatChecker) {
        return Props.create(JoinSeedNodeProcess.class,
                () -> new JoinSeedNodeProcess(cluster, seedNodes, joinConfigCompatChecker));
    }

    private final List<Address> seedNodes;
    private final Set<Address> otherSeedNodes;
    private int attempt = 0;

    private JoinSeedNodeProcess(
            Cluster cluster, List<Address> seedNodes, JoinConfigCompatChecker joinConfigCompatChecker) {
        super(cluster, joinConfigCompatChecker);
        if (seedNodes.isEmpty() || seedNodes.getFirst().equals(selfAddress)) {
            throw new IllegalArgumentException("Join seed node should not be done");
        }
        this.seedNodes = List.copyOf(seedNodes);
        this.otherSeedNodes = new HashSet<>(seedNodes);
        this.otherSeedNodes.remove(selfAddress);
        getContext().setReceiveTimeout(cluster.settings().SeedNodeTimeout);
    }

    @Override
    public void preStart() {
        getSelf().tell(InternalClusterAction.JoinSeedNode.INSTANCE, getSelf());
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(InternalClusterAction.JoinSeedNode.class, ignored -> {
                    attempt += 1;
                    receiveJoinSeedNode(otherSeedNodes);
                })
                .match(InternalClusterAction.InitJoinAck.class, this::onInitJoinAck)
                .match(InternalClusterAction.InitJoinNack.class, ignored -> { })
                .match(ReceiveTimeout.class, ignored -> onTimeout())
                .build();
    }

    private void onInitJoinAck(InternalClusterAction.InitJoinAck ack) {
        switch (ack.configCheck()) {
            case InternalClusterAction.CompatibleConfig cc ->
                    receiveInitJoinAckCompatibleConfig(ack.address(), getSender(), cc, this::doneReceive);
            case InternalClusterAction.UncheckedConfig ignored ->
                    receiveInitJoinAckUncheckedConfig(ack.address(), getSender(), this::doneReceive);
            case InternalClusterAction.IncompatibleConfig ignored ->
                    receiveInitJoinAckIncompatibleConfig(ack.address(), getSender(), this::doneReceive);
            case InternalClusterAction.ConfigCheckUnsupportedByJoiningNode ignored ->
                    receiveInitJoinAckUncheckedConfig(ack.address(), getSender(), this::doneReceive);
        }
    }

    private void onTimeout() {
        if (attempt >= 2) {
            log().warning(
                    "Couldn't join seed nodes after [{}] attempts, will try again. seed-nodes=[{}]",
                    attempt,
                    seedNodes.stream().filter(a -> !a.equals(selfAddress)).toList());
        }
        getSelf().tell(InternalClusterAction.JoinSeedNode.INSTANCE, getSelf());
    }

    private Receive doneReceive() {
        return receiveBuilder()
                .match(InternalClusterAction.InitJoinAck.class, ignored -> { })
                .match(ReceiveTimeout.class, ignored -> getContext().stop(getSelf()))
                .build();
    }
}
