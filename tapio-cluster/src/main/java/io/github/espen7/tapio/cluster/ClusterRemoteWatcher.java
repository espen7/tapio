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
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.Dispatchers;
import io.github.espen7.tapio.remote.FailureDetectorRegistry;
import io.github.espen7.tapio.remote.RemoteSettings;
import io.github.espen7.tapio.remote.RemoteWatcher;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：面向集群节点的 {@link RemoteWatcher} 特化实现。
 *
 * <p>跟踪集群成员集合并在成员被移除（{@link ClusterEvent.MemberRemoved}）时发布
 * {@code AddressTerminated} 及对 {@code Down} 移除节点执行隔离。</p>
 */
@InternalApi
final class ClusterRemoteWatcher extends RemoteWatcher {
    private final Cluster cluster;
    private final Set<Address> clusterNodes = new HashSet<>();

    static Props props(FailureDetectorRegistry<Address> failureDetector, RemoteSettings settings) {
        return Props.create(ClusterRemoteWatcher.class, () -> new ClusterRemoteWatcher(failureDetector, settings))
                .withDispatcher(Dispatchers.InternalDispatcherId)
                .withDeploy(Deploy.local);
    }

    private ClusterRemoteWatcher(FailureDetectorRegistry<Address> failureDetector, RemoteSettings settings) {
        super(
                failureDetector,
                settings.WatchHeartBeatInterval,
                settings.WatchUnreachableReaperInterval,
                settings.WatchHeartbeatExpectedResponseAfter);
        this.cluster = Cluster.get(getContext().getSystem());
    }

    @Override
    public void preStart() throws Exception {
        super.preStart();
        cluster.subscribe(getSelf(), ClusterEvent.MemberEvent.class);
    }

    @Override
    public void postStop() throws Exception {
        super.postStop();
        cluster.unsubscribe(getSelf());
    }

    @Override
    protected boolean shouldWatch(io.github.espen7.tapio.actor.InternalActorRef watchee) {
        return true;
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ClusterEvent.CurrentClusterState.class, state -> {
                    clusterNodes.clear();
                    for (Member m : state.members()) {
                        if (!m.address().equals(cluster.selfAddress())) {
                            clusterNodes.add(m.address());
                        }
                    }
                })
                .match(ClusterEvent.MemberJoined.class, ev -> {
                    if (!ev.member().address().equals(cluster.selfAddress())) {
                        clusterNodes.add(ev.member().address());
                    }
                })
                .match(ClusterEvent.MemberUp.class, ev -> {
                    if (!ev.member().address().equals(cluster.selfAddress())) {
                        clusterNodes.add(ev.member().address());
                    }
                })
                .match(ClusterEvent.MemberWeaklyUp.class, ev -> {
                    if (!ev.member().address().equals(cluster.selfAddress())) {
                        clusterNodes.add(ev.member().address());
                    }
                })
                .match(ClusterEvent.MemberRemoved.class, ev -> {
                    Member m = ev.member();
                    if (!m.address().equals(cluster.selfAddress())) {
                        clusterNodes.remove(m.address());
                        if (ev.previousStatus() == MemberStatus.Down
                                && ((io.github.espen7.tapio.actor.ExtendedActorSystem) getContext().getSystem())
                                        .provider() instanceof io.github.espen7.tapio.remote.RemoteActorRefProvider rarp) {
                            rarp.quarantine(
                                    m.address(),
                                    Optional.of(m.uniqueAddress().longUid()),
                                    "Cluster member removed, previous status [" + ev.previousStatus() + "]");
                        }
                        publishAddressTerminated(m.address());
                    }
                })
                .match(ClusterEvent.MemberEvent.class, ignored -> { })
                .build()
                .orElse(super.createReceive());
    }
}
