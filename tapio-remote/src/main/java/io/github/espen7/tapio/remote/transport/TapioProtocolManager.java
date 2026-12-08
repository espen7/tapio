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

import com.typesafe.config.Config;
import io.github.espen7.tapio.ConfigurationException;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.OneForOneStrategy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.SupervisorStrategy;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.event.EventStream;
import io.github.espen7.tapio.remote.AddressUidExtension;
import io.github.espen7.tapio.remote.FailureDetector;
import io.github.espen7.tapio.remote.RARP;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * INTERNAL API：在 {@code /system/transports} 下托管所有入站与出站 {@link ProtocolStateActor} 的管理 Actor。
 */
@InternalApi
public final class TapioProtocolManager extends ActorTransportAdapterManager {

    private final Transport wrappedTransport;
    private final TapioProtocolSettings settings;

    /**
     * 创建 {@link TapioProtocolManager} 的 {@link Props}。
     *
     * @param wrappedTransport 底层传输
     * @param settings Tapio 协议配置
     * @return Actor {@link Props}
     */
    public static Props props(Transport wrappedTransport, TapioProtocolSettings settings) {
        return Props.create(TapioProtocolManager.class, () -> new TapioProtocolManager(wrappedTransport, settings));
    }

    private TapioProtocolManager(Transport wrappedTransport, TapioProtocolSettings settings) {
        this.wrappedTransport = wrappedTransport;
        this.settings = settings;
    }

    @Override
    public SupervisorStrategy supervisorStrategy() {
        return new OneForOneStrategy(cause -> SupervisorStrategy.Directive.Stop);
    }

    private String actorNameFor(Address remoteAddress) {
        return "tapioProtocol-" + URLEncoder.encode(remoteAddress.toString(), StandardCharsets.UTF_8) + "-" + nextId();
    }

    @Override
    protected Receive ready() {
        return receiveBuilder()
                .match(Transport.InboundAssociation.class, ia -> {
                    AssociationHandle handle = ia.association();
                    long addressUid = AddressUidExtension.INSTANCE.get(getContext().getSystem()).longAddressUid();
                    FailureDetector fd = createTransportFailureDetector();
                    getContext().actorOf(
                            RARP.INSTANCE.get(getContext().getSystem()).configureDispatcher(
                                    ProtocolStateActor.inboundProps(
                                            new TapioPduCodec.HandshakeInfo(localAddress, addressUid),
                                            handle,
                                            associationListener,
                                            settings,
                                            fd)),
                            actorNameFor(handle.remoteAddress()));
                })
                .match(ActorTransportAdapter.AssociateUnderlying.class, msg ->
                        createOutboundStateActor(msg.remoteAddress(), msg.statusPromise(), Optional.empty()))
                .match(TapioProtocolTransport.AssociateUnderlyingRefuseUid.class, msg ->
                        createOutboundStateActor(msg.remoteAddress(), msg.statusPromise(), msg.refuseUid()))
                .build();
    }

    private void createOutboundStateActor(
            Address remoteAddress,
            CompletableFuture<AssociationHandle> statusPromise,
            Optional<Long> refuseUid) {
        long addressUid = AddressUidExtension.INSTANCE.get(getContext().getSystem()).longAddressUid();
        FailureDetector fd = createTransportFailureDetector();
        getContext().actorOf(
                RARP.INSTANCE.get(getContext().getSystem()).configureDispatcher(
                        ProtocolStateActor.outboundProps(
                                new TapioPduCodec.HandshakeInfo(localAddress, addressUid),
                                remoteAddress,
                                statusPromise,
                                wrappedTransport,
                                settings,
                                fd,
                                refuseUid)),
                actorNameFor(remoteAddress));
    }

    private FailureDetector createTransportFailureDetector() {
        ExtendedActorSystem ext = (ExtendedActorSystem) getContext().getSystem();
        try {
            return ext.dynamicAccess().createInstanceFor(
                    settings.TransportFailureDetectorImplementationClass,
                    FailureDetector.class,
                    List.of(Map.entry(Config.class, settings.TransportFailureDetectorConfig),
                            Map.entry(EventStream.class, ext.eventStream())));
        } catch (Throwable t) {
            throw new ConfigurationException(
                    "Cannot instantiate transport FailureDetector ["
                            + settings.TransportFailureDetectorImplementationClass + "]", t);
        }
    }
}
