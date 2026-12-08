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

import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.ActorSelectionMessage;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.InternalActorRef;
import io.github.espen7.tapio.actor.PossiblyHarmful;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.sysmsg.SystemMessage;
import io.github.espen7.tapio.event.LoggingAdapter;

import java.io.NotSerializableException;
import java.util.Optional;

/**
 * INTERNAL API：默认入站远程消息派发器，支持 {@code UntrustedMode} 过滤、{@link ActorSelection} 与系统消息派发。
 */
@InternalApi
public class DefaultMessageDispatcher implements InboundMessageDispatcher {

    private final ExtendedActorSystem system;
    private final RemoteActorRefProvider provider;
    private final LoggingAdapter log;
    private final RemoteDaemon remoteDaemon;

    /**
     * 构造默认消息派发器。
     *
     * @param system 所属系统
     * @param provider 关联的远程 Provider
     * @param log 日志适配器
     */
    public DefaultMessageDispatcher(
            ExtendedActorSystem system,
            RemoteActorRefProvider provider,
            LoggingAdapter log) {
        this.system = system;
        this.provider = provider;
        this.log = log;
        this.remoteDaemon = provider.remoteDaemon();
    }

    @Override
    public void dispatch(
            InternalActorRef recipient,
            Address recipientAddress,
            WireFormats.SerializedMessage serializedMessage,
            Optional<ActorRef> senderOption) {
        RemoteSettings settings = provider.remoteSettings();
        Object payload;
        try {
            payload = MessageSerializer.deserialize(system, serializedMessage);
        } catch (NotSerializableException e) {
            throw new IllegalStateException(e);
        }
        ActorRef sender = senderOption.orElse(system.deadLetters());
        if (recipient == remoteDaemon) {
            if (settings.UntrustedMode) {
                log.debug("dropping daemon message in untrusted mode");
            } else {
                logMessageReceived(settings, "daemon message", payload, recipient, sender);
                remoteDaemon.tell(payload, sender);
            }
            return;
        }
        if (recipient.isLocal()) {
            logMessageReceived(settings, "local message", payload, recipient, sender);
            switch (payload) {
                case ActorSelectionMessage sel -> {
                    String path = sel.elements().stream()
                            .map(Object::toString)
                            .collect(java.util.stream.Collectors.joining("/", "/", ""));
                    if (settings.UntrustedMode && (!settings.TrustedSelectionPaths.contains(path)
                            || sel.message() instanceof PossiblyHarmful
                            || recipient != provider.rootGuardian())) {
                        log.debug(
                                "operating in UntrustedMode, dropping inbound actor selection to [{}], "
                                        + "allow it by adding the path to 'tapio.remote.classic.trusted-selection-paths' configuration",
                                path);
                    } else {
                        ActorSelection.deliverSelection(recipient, sender, sel);
                    }
                }
                case PossiblyHarmful harmful when settings.UntrustedMode -> log.debug(
                        "operating in UntrustedMode, dropping inbound PossiblyHarmful message of type [{}]",
                        harmful.getClass().getName());
                case SystemMessage sysMsg -> recipient.sendSystemMessage(sysMsg);
                default -> recipient.tell(payload, sender);
            }
            return;
        }
        if (recipient instanceof RemoteActorRef && !settings.UntrustedMode) {
            logMessageReceived(settings, "remote-destined message", payload, recipient, sender);
            if (provider.transport().addresses().contains(recipientAddress)) {
                recipient.tell(payload, sender);
            } else {
                log.error(
                        "dropping message [{}] for non-local recipient [{}] arriving at [{}] inbound addresses are [{}]",
                        payload == null ? null : payload.getClass(),
                        recipient,
                        recipientAddress,
                        provider.transport().addresses());
            }
            return;
        }
        log.error(
                "dropping message [{}] for unknown recipient [{}] arriving at [{}] inbound addresses are [{}]",
                payload == null ? null : payload.getClass(),
                recipient,
                recipientAddress,
                provider.transport().addresses());
    }

    private void logMessageReceived(
            RemoteSettings settings, String messageType, Object payload, InternalActorRef recipient, ActorRef sender) {
        if (settings.LogReceive && log.isDebugEnabled()) {
            log.debug("received {} RemoteMessage: [{}] to [{}]<+[{}] from [{}]",
                    messageType, payload, recipient, recipient.path(), sender);
        }
    }
}
