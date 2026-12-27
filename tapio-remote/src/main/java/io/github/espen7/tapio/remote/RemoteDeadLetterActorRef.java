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
package io.github.espen7.tapio.remote;

import io.github.espen7.tapio.actor.ActorPath;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorRefProvider;
import io.github.espen7.tapio.actor.DeadLetter;
import io.github.espen7.tapio.actor.DeadLetterActorRef;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.event.EventStream;

/**
 * INTERNAL API：解包 {@link EndpointManager.Send} 后再发布死信的远程 DeadLetterActorRef。
 *
 * <p>携带系统消息序号（{@code seqOpt.isPresent()}）的 {@link EndpointManager.Send}
 * 仍可能被可靠投递层重传，因此不会发布为死信。</p>
 */
@InternalApi
final class RemoteDeadLetterActorRef extends DeadLetterActorRef {
    private final ActorRefProvider provider;

    RemoteDeadLetterActorRef(ActorRefProvider provider, ActorPath path, EventStream eventStream) {
        super(provider, path, eventStream);
        this.provider = provider;
    }

    @Override
    public void tell(Object message, ActorRef sender) {
        if (message instanceof EndpointManager.Send send) {
            if (send.seqOpt().isEmpty()) {
                super.tell(new DeadLetter(send.message(), send.senderOption().orElse(provider.deadLetters()),
                        send.recipient()), sender);
            }
            return;
        }
        if (message instanceof DeadLetter dl && dl.message() instanceof EndpointManager.Send send) {
            if (send.seqOpt().isEmpty()) {
                super.tell(new DeadLetter(send.message(), send.senderOption().orElse(provider.deadLetters()),
                        send.recipient()), sender);
            }
            return;
        }
        super.tell(message, sender);
    }
}
