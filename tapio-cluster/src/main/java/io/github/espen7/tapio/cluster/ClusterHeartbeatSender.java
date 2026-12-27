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
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.RootActorPath;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.remote.FailureDetectorRegistry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * INTERNAL API：向集群成员环上的邻居节点周期性发送心跳并更新失效检测器。
 */
@InternalApi
public final class ClusterHeartbeatSender extends AbstractLoggingActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    private enum HeartbeatTick {
        INSTANCE
    }

    private record ExpectedFirstHeartbeat(UniqueAddress from) {
    }

    private final Cluster cluster;
    private final ClusterSettings settings;
    private final UniqueAddress selfUniqueAddress;
    private final FailureDetectorRegistry<Address> failureDetector;
    private final Cancellable heartbeatTask;
    private final AtomicLong seqNr = new AtomicLong(0L);
    private final Set<UniqueAddress> allMembers = new HashSet<>();
    private final Set<UniqueAddress> unreachableMembers = new HashSet<>();
    private final Set<UniqueAddress> oldReceiversNowUnreachable = new HashSet<>();
    private Set<UniqueAddress> myReceivers = Set.of();

    private ClusterHeartbeatSender(Cluster cluster) {
        this.cluster = cluster;
        this.settings = cluster.settings();
        this.selfUniqueAddress = cluster.selfUniqueAddress();
        this.failureDetector = cluster.failureDetector();
        Duration initialDelay = settings.PeriodicTasksInitialDelay.compareTo(settings.HeartbeatInterval) >= 0
                ? settings.PeriodicTasksInitialDelay
                : settings.HeartbeatInterval;
        this.heartbeatTask = getContext().system().scheduler().scheduleWithFixedDelay(
                initialDelay,
                settings.HeartbeatInterval,
                getSelf(),
                HeartbeatTick.INSTANCE,
                getContext().dispatcher(),
                getSelf());
    }

    /**
     * 创建 {@link ClusterHeartbeatSender} 的 {@link Props}。
     *
     * @param cluster 所属 {@link Cluster} 扩展实例
     * @return Actor {@link Props}
     */
    public static Props props(Cluster cluster) {
        return Props.create(ClusterHeartbeatSender.class, () -> new ClusterHeartbeatSender(cluster));
    }

    @Override
    public void preStart() {
        cluster.subscribe(
                getSelf(),
                ClusterEvent.SubscriptionInitialStateMode.InitialStateAsSnapshot,
                ClusterEvent.MemberEvent.class,
                ClusterEvent.ReachabilityEvent.class);
    }

    @Override
    public void postStop() throws Exception {
        for (UniqueAddress target : activeReceivers()) {
            failureDetector.remove(target.address());
        }
        heartbeatTask.cancel();
        cluster.unsubscribe(getSelf());
        super.postStop();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(HeartbeatTick.class, ignored -> sendHeartbeats())
                .match(ClusterMessages.HeartbeatRsp.class, rsp -> {
                    UniqueAddress from = rsp.from();
                    if (myReceivers.contains(from) || oldReceiversNowUnreachable.contains(from)) {
                        failureDetector.heartbeat(from.address());
                        if (oldReceiversNowUnreachable.remove(from) && !myReceivers.contains(from)) {
                            failureDetector.remove(from.address());
                        }
                    }
                })
                .match(ExpectedFirstHeartbeat.class, msg -> {
                    if (activeReceivers().contains(msg.from()) && !failureDetector.isMonitoring(msg.from().address())) {
                        failureDetector.heartbeat(msg.from().address());
                    }
                })
                .match(ClusterEvent.CurrentClusterState.class, state -> {
                    allMembers.clear();
                    allMembers.add(selfUniqueAddress);
                    for (Member m : state.members()) {
                        if (m.status() != MemberStatus.Removed && m.dataCenter().equals(cluster.selfDataCenter())) {
                            allMembers.add(m.uniqueAddress());
                        }
                    }
                    unreachableMembers.clear();
                    for (Member m : state.unreachable()) {
                        if (m.dataCenter().equals(cluster.selfDataCenter())) {
                            unreachableMembers.add(m.uniqueAddress());
                        }
                    }
                    updateTargets();
                })
                .match(ClusterEvent.MemberRemoved.class, removed -> {
                    Member m = removed.member();
                    if (!m.dataCenter().equals(cluster.selfDataCenter())) {
                        return;
                    }
                    if (m.uniqueAddress().equals(selfUniqueAddress)) {
                        getContext().stop(getSelf());
                        return;
                    }
                    allMembers.remove(m.uniqueAddress());
                    unreachableMembers.remove(m.uniqueAddress());
                    updateTargets();
                    failureDetector.remove(m.address());
                    oldReceiversNowUnreachable.remove(m.uniqueAddress());
                })
                .match(ClusterEvent.MemberEvent.class, ev -> {
                    Member m = ev.member();
                    if (!m.uniqueAddress().equals(selfUniqueAddress)
                            && m.dataCenter().equals(cluster.selfDataCenter())
                            && allMembers.add(m.uniqueAddress())) {
                        updateTargets();
                    }
                })
                .match(ClusterEvent.UnreachableMember.class, ev -> {
                    if (ev.member().dataCenter().equals(cluster.selfDataCenter())
                            && unreachableMembers.add(ev.member().uniqueAddress())) {
                        updateTargets();
                    }
                })
                .match(ClusterEvent.ReachableMember.class, ev -> {
                    if (ev.member().dataCenter().equals(cluster.selfDataCenter())
                            && unreachableMembers.remove(ev.member().uniqueAddress())) {
                        updateTargets();
                    }
                })
                .build();
    }

    private Set<UniqueAddress> activeReceivers() {
        if (oldReceiversNowUnreachable.isEmpty()) {
            return myReceivers;
        }
        Set<UniqueAddress> union = new HashSet<>(myReceivers);
        union.addAll(oldReceiversNowUnreachable);
        return union;
    }

    private void updateTargets() {
        allMembers.add(selfUniqueAddress);
        List<UniqueAddress> ring = new ArrayList<>(allMembers);
        ring.sort(Comparator.comparingInt(UniqueAddress::hashCode)
                .thenComparing((a, b) -> Member.ADDRESS_ORDERING.compare(a.address(), b.address())));
        Set<UniqueAddress> next = new HashSet<>();
        int maxCount = settings.MonitoredByNrOfMembers;
        if (maxCount >= ring.size() - 1) {
            for (UniqueAddress ua : ring) {
                if (!ua.equals(selfUniqueAddress)) {
                    next.add(ua);
                }
            }
        } else {
            int selfIdx = ring.indexOf(selfUniqueAddress);
            int remaining = maxCount;
            for (int offset = 1; offset < ring.size() && remaining > 0; offset++) {
                UniqueAddress candidate = ring.get((selfIdx + offset) % ring.size());
                boolean isUnreachable = unreachableMembers.contains(candidate);
                if (isUnreachable && next.size() >= maxCount) {
                    continue;
                }
                next.add(candidate);
                if (!isUnreachable) {
                    remaining--;
                }
            }
        }
        for (UniqueAddress old : myReceivers) {
            if (!next.contains(old)) {
                if (failureDetector.isAvailable(old.address())) {
                    failureDetector.remove(old.address());
                } else {
                    oldReceiversNowUnreachable.add(old);
                }
            }
        }
        this.myReceivers = Collections.unmodifiableSet(next);
    }

    private void sendHeartbeats() {
        long seq = seqNr.incrementAndGet();
        long now = System.nanoTime();
        for (UniqueAddress target : activeReceivers()) {
            if (!failureDetector.isMonitoring(target.address())) {
                getContext().system().scheduler().scheduleOnce(
                        settings.HeartbeatExpectedResponseAfter,
                        getSelf(),
                        new ExpectedFirstHeartbeat(target),
                        getContext().dispatcher(),
                        getSelf());
            }
            ActorSelection sel = getContext().actorSelection(
                    new RootActorPath(target.address())
                            .child("system")
                            .child("cluster")
                            .child("heartbeatReceiver"));
            sel.tell(new ClusterMessages.Heartbeat(selfUniqueAddress.address(), seq, now), getSelf());
        }
    }
}
