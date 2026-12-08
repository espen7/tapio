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

import io.github.espen7.tapio.Done;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.CoordinatedShutdown;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.pattern.Patterns;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * INTERNAL API：集群顶级监督守护 Actor（{@code /system/cluster}），
 * 延迟拉起 {@link ClusterCoreSupervisor} 与 {@link ClusterHeartbeatReceiver}，
 * 并负责挂载 {@link CoordinatedShutdown} 阶段任务及成员状态一次性监听器。
 */
@InternalApi
public final class ClusterDaemon extends AbstractActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    private final Cluster cluster;
    private final JoinConfigCompatChecker joinConfigCompatChecker;
    private final CompletableFuture<Done> clusterShutdown = new CompletableFuture<>();
    private final CoordinatedShutdown coordShutdown;
    private ActorRef coreSupervisor;

    /**
     * 创建 {@link ClusterDaemon} 的 {@link Props}。
     *
     * @param cluster 所属 {@link Cluster} 扩展实例
     * @param joinConfigCompatChecker 加入配置兼容性校验器
     * @return Actor {@link Props}
     */
    public static Props props(Cluster cluster, JoinConfigCompatChecker joinConfigCompatChecker) {
        return Props.create(ClusterDaemon.class, () -> new ClusterDaemon(cluster, joinConfigCompatChecker));
    }

    private ClusterDaemon(Cluster cluster, JoinConfigCompatChecker joinConfigCompatChecker) {
        this.cluster = cluster;
        this.joinConfigCompatChecker = joinConfigCompatChecker;
        this.coordShutdown = CoordinatedShutdown.get(getContext().system());
        this.coordShutdown.addTask(CoordinatedShutdown.PhaseClusterLeave, "leave", () -> {
            if (cluster.isTerminated() || cluster.selfMember().status() == MemberStatus.Down) {
                return CompletableFuture.completedFuture(Done.done());
            }
            Duration timeout = coordShutdown.timeout(CoordinatedShutdown.PhaseClusterLeave);
            return Patterns.ask(getSelf(), CoordinatedShutdownLeave.LeaveReq.INSTANCE, timeout)
                    .thenApply(ignored -> Done.done());
        });
        this.coordShutdown.addTask(CoordinatedShutdown.PhaseClusterShutdown, "wait-shutdown",
                () -> clusterShutdown);
    }

    @Override
    public void postStop() throws Exception {
        clusterShutdown.complete(Done.done());
        if (cluster.settings().RunCoordinatedShutdownWhenDown) {
            coordShutdown.run(CoordinatedShutdown.ClusterDowningReason.INSTANCE, Optional.empty());
        }
        super.postStop();
    }

    private void createChildren() {
        String dispatcher = getContext().props().dispatcher();
        this.coreSupervisor = getContext().actorOf(
                ClusterCoreSupervisor.props(cluster, joinConfigCompatChecker).withDispatcher(dispatcher),
                "core");
        getContext().actorOf(
                ClusterHeartbeatReceiver.props(cluster.selfUniqueAddress()).withDispatcher(dispatcher),
                "heartbeatReceiver");
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(InternalClusterAction.GetClusterCoreRef.class, msg -> {
                    if (coreSupervisor == null) {
                        createChildren();
                    }
                    coreSupervisor.tell(msg, getSender());
                })
                .match(InternalClusterAction.AddOnMemberUpListener.class, msg ->
                        getContext().actorOf(
                                OnMemberStatusChangedListener.props(cluster, msg.callback(), MemberStatus.Up)
                                        .withDeploy(Deploy.local)))
                .match(InternalClusterAction.AddOnMemberRemovedListener.class, msg ->
                        getContext().actorOf(
                                OnMemberStatusChangedListener.props(cluster, msg.callback(), MemberStatus.Removed)
                                        .withDeploy(Deploy.local)))
                .match(CoordinatedShutdownLeave.LeaveReq.class, msg -> {
                    ActorRef ref = getContext().actorOf(
                            CoordinatedShutdownLeave.props(cluster).withDispatcher(getContext().props().dispatcher()));
                    ref.tell(msg, getSender());
                })
                .build();
    }
}
