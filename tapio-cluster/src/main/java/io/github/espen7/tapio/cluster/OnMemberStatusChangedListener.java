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

import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;

/**
 * INTERNAL API：在当前节点达到指定 {@link MemberStatus}（{@code Up} 或 {@code Removed}）时触发一次性回调的监听 Actor。
 */
@InternalApi
public final class OnMemberStatusChangedListener extends AbstractLoggingActor {
    private final Cluster cluster;
    private final Runnable callback;
    private final MemberStatus status;
    private final Class<?> channel;
    private boolean triggered = false;

    /** 创建 {@link OnMemberStatusChangedListener} 的 {@link Props}。 */
    public static Props props(Cluster cluster, Runnable callback, MemberStatus status) {
        return Props.create(OnMemberStatusChangedListener.class,
                () -> new OnMemberStatusChangedListener(cluster, callback, status));
    }

    private OnMemberStatusChangedListener(Cluster cluster, Runnable callback, MemberStatus status) {
        this.cluster = cluster;
        this.callback = callback;
        this.status = status;
        if (status == MemberStatus.Up) {
            this.channel = ClusterEvent.MemberUp.class;
        } else if (status == MemberStatus.Removed) {
            this.channel = ClusterEvent.MemberRemoved.class;
        } else {
            throw new IllegalArgumentException(
                    "Expected Up or Removed in OnMemberStatusChangedListener, got [" + status + "]");
        }
    }

    @Override
    public void preStart() {
        cluster.subscribe(getSelf(), channel);
    }

    @Override
    public void postStop() throws Exception {
        if (status == MemberStatus.Removed && !triggered) {
            done();
        }
        cluster.unsubscribe(getSelf());
        super.postStop();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ClusterEvent.CurrentClusterState.class, state -> {
                    for (Member m : state.members()) {
                        if (isTriggered(m)) {
                            done();
                            break;
                        }
                    }
                })
                .match(ClusterEvent.MemberUp.class, up -> {
                    if (isTriggered(up.member())) {
                        done();
                    }
                })
                .match(ClusterEvent.MemberRemoved.class, rem -> {
                    if (isTriggered(rem.member())) {
                        done();
                    }
                })
                .build();
    }

    private boolean isTriggered(Member m) {
        return m.uniqueAddress().equals(cluster.selfUniqueAddress()) && m.status() == status;
    }

    private void done() {
        if (triggered) {
            return;
        }
        triggered = true;
        try {
            callback.run();
        } catch (Throwable t) {
            if (!io.github.espen7.tapio.util.NonFatal.apply(t)) {
                io.github.espen7.tapio.actor.ActorCell.throwUnchecked(t);
            }
            log().error(t, "[On{}] callback failed with [{}]", channel.getSimpleName(), t.getMessage());
        } finally {
            getContext().stop(getSelf());
        }
    }
}
