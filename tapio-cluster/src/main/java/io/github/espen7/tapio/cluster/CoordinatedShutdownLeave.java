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
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;

/**
 * INTERNAL API：在 {@code CoordinatedShutdown} 的 {@code cluster-leave} 阶段等待节点进入离开/下线状态后完成应答的辅助 Actor。
 */
@InternalApi
public final class CoordinatedShutdownLeave extends AbstractActor {

    /** 触发集群离开并等待确认的请求单例。 */
    public enum LeaveReq {
        INSTANCE
    }

    private final Cluster cluster;

    /** 创建 {@link CoordinatedShutdownLeave} 的 {@link Props}。 */
    public static Props props(Cluster cluster) {
        return Props.create(CoordinatedShutdownLeave.class, () -> new CoordinatedShutdownLeave(cluster));
    }

    private CoordinatedShutdownLeave(Cluster cluster) {
        this.cluster = cluster;
    }

    @Override
    public void postStop() throws Exception {
        cluster.unsubscribe(getSelf());
        super.postStop();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(LeaveReq.class, ignored -> {
                    cluster.leave(cluster.selfAddress());
                    cluster.subscribe(getSelf(),
                            ClusterEvent.MemberLeft.class,
                            ClusterEvent.MemberDowned.class,
                            ClusterEvent.MemberRemoved.class);
                    getContext().become(waitingLeaveCompleted(getSender()));
                })
                .build();
    }

    private Receive waitingLeaveCompleted(ActorRef replyTo) {
        return receiveBuilder()
                .match(ClusterEvent.CurrentClusterState.class, s -> {
                    if (s.members().isEmpty()) {
                        done(replyTo);
                    } else {
                        for (Member m : s.members()) {
                            if (m.uniqueAddress().equals(cluster.selfUniqueAddress())
                                    && (m.status() == MemberStatus.Leaving
                                    || m.status() == MemberStatus.Exiting
                                    || m.status() == MemberStatus.Down)) {
                                done(replyTo);
                                break;
                            }
                        }
                    }
                })
                .match(ClusterEvent.MemberLeft.class, ml -> {
                    if (ml.member().uniqueAddress().equals(cluster.selfUniqueAddress())) {
                        done(replyTo);
                    }
                })
                .match(ClusterEvent.MemberDowned.class, md -> {
                    if (md.member().uniqueAddress().equals(cluster.selfUniqueAddress())) {
                        done(replyTo);
                    }
                })
                .match(ClusterEvent.MemberRemoved.class, mr -> {
                    if (mr.member().uniqueAddress().equals(cluster.selfUniqueAddress())) {
                        done(replyTo);
                    }
                })
                .build();
    }

    private void done(ActorRef replyTo) {
        replyTo.tell(Done.done(), getSelf());
        getContext().stop(getSelf());
    }
}
