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
package io.github.espen7.tapio.remote.transport;

import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.pattern.Patterns;

import java.util.ArrayDeque;
import java.util.Queue;

/**
 * INTERNAL API：所有传输适配器管理 Actor 的基类，在监听监听器就绪前缓存到来的请求并在就绪后回放。
 */
@InternalApi
public abstract class ActorTransportAdapterManager extends AbstractActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    private final Queue<Object> delayedEvents = new ArrayDeque<>();
    protected Transport.AssociationEventListener associationListener;
    protected Address localAddress;
    private long uniqueId = 0L;

    /** 生成单调递增的子 Actor 序号。 */
    protected final long nextId() {
        uniqueId += 1L;
        return uniqueId;
    }

    /** 监听器就绪后切换到的业务接收行为。 */
    protected abstract Receive ready();

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ActorTransportAdapter.ListenUnderlying.class, msg -> {
                    this.localAddress = msg.listenAddress();
                    Patterns.pipe(
                                    msg.upstreamListener().thenApply(ActorTransportAdapter.ListenerRegistered::new),
                                    getContext().dispatcher())
                            .to(getSelf());
                })
                .match(ActorTransportAdapter.ListenerRegistered.class, msg -> {
                    this.associationListener = msg.listener();
                    Object queued;
                    while ((queued = delayedEvents.poll()) != null) {
                        getSelf().tell(queued, ActorRef.noSender);
                    }
                    getContext().become(ready());
                })
                .matchAny(delayedEvents::offer)
                .build();
    }
}
