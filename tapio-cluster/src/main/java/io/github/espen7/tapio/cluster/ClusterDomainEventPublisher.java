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

import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.event.EventStream;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：负责管理集群领域事件订阅并向 {@link EventStream} 发布增量差异事件。
 */
@InternalApi
public final class ClusterDomainEventPublisher extends AbstractActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    private final Cluster cluster;
    private final UniqueAddress selfUniqueAddress;
    private final MembershipState emptyMembershipState;
    private MembershipState membershipState;

    /** 创建 {@link ClusterDomainEventPublisher} 的 {@link Props}。 */
    public static Props props(Cluster cluster) {
        return Props.create(ClusterDomainEventPublisher.class, () -> new ClusterDomainEventPublisher(cluster));
    }

    private ClusterDomainEventPublisher(Cluster cluster) {
        this.cluster = cluster;
        this.selfUniqueAddress = cluster.selfUniqueAddress();
        this.emptyMembershipState = new MembershipState(
                Gossip.EMPTY,
                cluster.selfUniqueAddress(),
                cluster.settings().SelfDataCenter,
                cluster.settings().CrossDcConnections);
        this.membershipState = this.emptyMembershipState;
    }

    @Override
    public void preRestart(Throwable reason, Optional<Object> message) {
    }

    @Override
    public void postStop() {
        publish(ClusterEvent.ClusterShuttingDown.INSTANCE);
        publishChanges(emptyMembershipState);
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(InternalClusterAction.PublishChangesAndCompleteExiting.class, pc -> {
                    publishChanges(pc.state());
                    pc.selfExiting().complete(io.github.espen7.tapio.Done.done());
                })
                .match(InternalClusterAction.PublishChanges.class, pc -> publishChanges(pc.state()))
                .match(ClusterEvent.CurrentInternalStats.class, this::publishInternalStats)
                .match(InternalClusterAction.SendCurrentClusterState.class,
                        cmd -> sendCurrentClusterState(cmd.receiver()))
                .match(InternalClusterAction.Subscribe.class,
                        sub -> subscribe(sub.subscriber(), sub.initialStateMode(), sub.to()))
                .match(InternalClusterAction.Unsubscribe.class,
                        unsub -> unsubscribe(unsub.subscriber(), unsub.to()))
                .match(InternalClusterAction.PublishEvent.class, pe -> publish(pe.event()))
                .build();
    }

    private EventStream eventStream() {
        return getContext().system().eventStream();
    }

    private void sendCurrentClusterState(ActorRef receiver) {
        Gossip g = membershipState.latestGossip();
        Set<Member> unreachable = new HashSet<>();
        for (UniqueAddress node : membershipState.dcReachabilityNoOutsideNodes().allUnreachableOrTerminated()) {
            if (!node.equals(selfUniqueAddress) && g.hasMember(node)) {
                unreachable.add(g.member(node));
            }
        }
        Set<Address> seenBy = new HashSet<>();
        for (UniqueAddress ua : g.seenBy()) {
            seenBy.add(ua.address());
        }
        Optional<Address> leader = membershipState.leader().map(UniqueAddress::address);
        Map<String, Optional<Address>> roleLeaderMap = new HashMap<>();
        for (String role : g.allRoles()) {
            roleLeaderMap.put(role, membershipState.roleLeader(role).map(UniqueAddress::address));
        }
        ClusterEvent.CurrentClusterState state = new ClusterEvent.CurrentClusterState(
                g.members(), unreachable, seenBy, leader, roleLeaderMap);
        receiver.tell(state, getSelf());
    }

    private void subscribe(
            ActorRef subscriber,
            ClusterEvent.SubscriptionInitialStateMode initMode,
            Set<Class<?>> to) {
        if (initMode == ClusterEvent.SubscriptionInitialStateMode.InitialStateAsEvents) {
            ClusterEvent.publishDiff(emptyMembershipState, membershipState, event -> {
                for (Class<?> c : to) {
                    if (c.isAssignableFrom(event.getClass())) {
                        subscriber.tell(event, getSelf());
                        break;
                    }
                }
            });
        } else {
            sendCurrentClusterState(subscriber);
        }

        for (Class<?> c : to) {
            eventStream().subscribe(subscriber, c);
        }
    }

    private void unsubscribe(ActorRef subscriber, Optional<Class<?>> to) {
        if (to.isEmpty()) {
            eventStream().unsubscribe(subscriber);
        } else {
            eventStream().unsubscribe(subscriber, to.get());
        }
    }

    private void publishChanges(MembershipState newState) {
        MembershipState oldState = this.membershipState;
        this.membershipState = newState;
        ClusterEvent.publishDiff(oldState, newState, this::publish);
    }

    private void publishInternalStats(ClusterEvent.CurrentInternalStats currentStats) {
        publish(currentStats);
    }

    private void publish(Object event) {
        eventStream().publish(event);
    }
}
