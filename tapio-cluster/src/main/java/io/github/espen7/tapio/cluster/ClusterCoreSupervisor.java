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
import io.github.espen7.tapio.actor.OneForOneStrategy;
import io.github.espen7.tapio.actor.PoisonPill;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.SupervisorStrategy;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.event.Logging;
import io.github.espen7.tapio.event.LoggingAdapter;

/**
 * INTERNAL API：监管 {@link ClusterDomainEventPublisher} 与 {@link ClusterCoreDaemon}，
 * 任一核心子 Actor 异常崩溃时停止自身并触发 {@link Cluster#shutdown()}。
 */
@InternalApi
public final class ClusterCoreSupervisor extends AbstractActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    private final Cluster cluster;
    private final JoinConfigCompatChecker joinConfigCompatChecker;
    private ActorRef coreDaemon;

    /** 创建 {@link ClusterCoreSupervisor} 的 {@link Props}。 */
    public static Props props(Cluster cluster, JoinConfigCompatChecker joinConfigCompatChecker) {
        return Props.create(ClusterCoreSupervisor.class,
                () -> new ClusterCoreSupervisor(cluster, joinConfigCompatChecker));
    }

    private ClusterCoreSupervisor(Cluster cluster, JoinConfigCompatChecker joinConfigCompatChecker) {
        this.cluster = cluster;
        this.joinConfigCompatChecker = joinConfigCompatChecker;
    }

    private void createChildren() {
        String dispatcher = getContext().props().dispatcher();
        ActorRef publisher = getContext().actorOf(
                ClusterDomainEventPublisher.props(cluster).withDispatcher(dispatcher),
                "publisher");
        this.coreDaemon = getContext().watch(getContext().actorOf(
                ClusterCoreDaemon.props(cluster, publisher, joinConfigCompatChecker).withDispatcher(dispatcher),
                "daemon"));
    }

    @Override
    public SupervisorStrategy supervisorStrategy() {
        return new OneForOneStrategy(cause -> {
            LoggingAdapter log = Logging.getLogger(getContext().system(), this, ClusterCoreSupervisor.class);
            log.error(cause, "ClusterCoreDaemon/Publisher crashed, [{}] - shutting down...", cause.getMessage());
            getSelf().tell(PoisonPill.getInstance(), getSelf());
            return SupervisorStrategy.Directive.Stop;
        });
    }

    @Override
    public void postStop() throws Exception {
        cluster.shutdown();
        super.postStop();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(InternalClusterAction.GetClusterCoreRef.class, ignored -> {
                    if (coreDaemon == null) {
                        createChildren();
                    }
                    getSender().tell(coreDaemon, getSelf());
                })
                .build();
    }
}
