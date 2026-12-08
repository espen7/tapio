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

import io.github.espen7.tapio.Done;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.OneForOneStrategy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.SupervisorStrategy;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.event.Logging;
import io.github.espen7.tapio.event.LoggingAdapter;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.remote.transport.TapioProtocolTransport;
import io.github.espen7.tapio.util.NonFatal;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * INTERNAL API：Classic Remoting 核心传输协调器，管理 {@code /system/transports} 与
 * {@code /system/endpointManager} Actor 体系、本地地址映射与启停控制。
 */
@InternalApi
public final class Remoting extends RemoteTransport {

    /** {@link EndpointManager} 在 {@code /system} 下的名称。 */
    public static final String EndpointManagerName = "endpointManager";

    /** 向 {@code /system/transports} 注册传输适配器管理 Actor 的命令。 */
    public record RegisterTransportActor(Props props, String name) implements NoSerializationVerificationNeeded {
    }

    /** 监管所有传输适配器管理 Actor 的守护容器。 */
    private static final class TransportSupervisor extends AbstractActor
            implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {
        @Override
        public SupervisorStrategy supervisorStrategy() {
            return new OneForOneStrategy(cause -> SupervisorStrategy.Directive.Restart);
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(RegisterTransportActor.class, msg -> {
                        ActorRef ref = getContext().actorOf(
                                RARP.INSTANCE.get(getContext().system())
                                        .configureDispatcher(msg.props().withDeploy(Deploy.local)),
                                msg.name());
                        getSender().tell(ref, getSelf());
                    })
                    .build();
        }
    }

    private final LoggingAdapter log;
    private final EventPublisher eventPublisher;
    private final ActorRef transportSupervisor;
    private volatile ActorRef endpointManager;
    private volatile Map<String, Set<EndpointManager.TransportAddress>> transportMapping = Map.of();
    private volatile Set<Address> addresses = Set.of();
    private volatile Address defaultAddress;

    /**
     * 构造 Classic Remoting 实例。
     *
     * @param system 所属 {@link ExtendedActorSystem}
     * @param provider 关联的 {@link RemoteActorRefProvider}
     */
    public Remoting(ExtendedActorSystem system, RemoteActorRefProvider provider) {
        super(system, provider);
        this.log = Logging.getLogger(system, this, getClass());
        RemoteSettings settings = provider.remoteSettings();
        this.eventPublisher = new EventPublisher(system, log, settings.RemoteLifecycleEventsLogLevel);
        this.transportSupervisor = system.systemActorOf(
                settings.configureDispatcher(Props.create(TransportSupervisor.class)),
                "transports");
    }

    @Override
    public LoggingAdapter log() {
        return log;
    }

    @Override
    public long systemUid() {
        return AddressUidExtension.INSTANCE.get(system).longAddressUid();
    }

    @Override
    public Set<Address> addresses() {
        return addresses;
    }

    @Override
    public Address defaultAddress() {
        return defaultAddress;
    }

    @Override
    public Address localAddressForRemote(Address remote) {
        Set<EndpointManager.TransportAddress> candidates = transportMapping.get(remote.protocol());
        if (candidates == null || candidates.isEmpty()) {
            if (defaultAddress != null) {
                return defaultAddress;
            }
            throw new RemoteTransportException(
                    "No transport is loaded for protocol: [" + remote.protocol() + "]", null);
        }
        List<EndpointManager.TransportAddress> responsible = new ArrayList<>();
        for (EndpointManager.TransportAddress entry : candidates) {
            if (entry.transport().isResponsibleFor(remote)) {
                responsible.add(entry);
            }
        }
        if (responsible.isEmpty()) {
            throw new RemoteTransportException(
                    "No transport is responsible for address: [" + remote + "] although protocol ["
                            + remote.protocol() + "] is available.",
                    null);
        }
        if (responsible.size() > 1) {
            throw new RemoteTransportException(
                    "Multiple transports are available for [" + remote + "]: " + responsible,
                    null);
        }
        return responsible.getFirst().address();
    }

    @Override
    public synchronized void start() {
        if (endpointManager != null) {
            log.warning("Remoting was already started. Ignoring start attempt.");
            return;
        }
        log.info("Starting remoting");
        RemoteSettings settings = provider.remoteSettings();
        ActorRef manager = system.systemActorOf(
                settings.configureDispatcher(
                        EndpointManager.props(settings.config, log).withDeploy(Deploy.local)),
                EndpointManagerName);
        this.endpointManager = manager;
        try {
            CompletableFuture<List<EndpointManager.TransportAddress>> addressesPromise = new CompletableFuture<>();
            manager.tell(new EndpointManager.Listen(addressesPromise), ActorRef.noSender);
            List<EndpointManager.TransportAddress> transports =
                    addressesPromise.get(settings.StartupTimeout.toMillis(), TimeUnit.MILLISECONDS);
            if (transports.isEmpty()) {
                throw new RemoteTransportException("No transport drivers were loaded.", null);
            }
            Map<String, Set<EndpointManager.TransportAddress>> baseMapping = new HashMap<>();
            for (EndpointManager.TransportAddress ta : transports) {
                baseMapping.computeIfAbsent(ta.address().protocol(), ignored -> new HashSet<>()).add(ta);
            }
            this.transportMapping = addProtocolsToMap(baseMapping, settings);
            this.defaultAddress = transports.getFirst().address();
            this.addresses = Collections.unmodifiableSet(
                    transports.stream().map(EndpointManager.TransportAddress::address).collect(Collectors.toSet()));

            log.info("Remoting started; listening on addresses :{}", addresses);
            manager.tell(EndpointManager.StartupFinished.INSTANCE, ActorRef.noSender);
            eventPublisher.notifyListeners(new RemotingListenEvent(this.addresses));
        } catch (TimeoutException e) {
            notifyError(
                    "Startup timed out. This is usually related to actor system host setting or host name resolution misconfiguration.",
                    e);
            throw new RemoteTransportException("Startup timed out", e);
        } catch (Throwable e) {
            if (!NonFatal.apply(e)) {
                throw (RuntimeException) e;
            }
            notifyError("Startup failed", e);
            if (e instanceof RuntimeException re) {
                throw re;
            }
            throw new RemoteTransportException("Startup failed", e);
        }
    }

    private Map<String, Set<EndpointManager.TransportAddress>> addProtocolsToMap(
            Map<String, Set<EndpointManager.TransportAddress>> map, RemoteSettings settings) {
        if (settings.AcceptProtocolNames.size() <= 1) {
            return map;
        }
        Map<String, Set<EndpointManager.TransportAddress>> expanded = new HashMap<>(map);
        for (Map.Entry<String, Set<EndpointManager.TransportAddress>> entry : map.entrySet()) {
            String proto = entry.getKey();
            boolean tcpProtocol = proto.endsWith(".tcp");
            for (String newProto : settings.AcceptProtocolNames) {
                if (tcpProtocol) {
                    expanded.put(newProto + ".tcp", entry.getValue());
                    expanded.put(newProto + ".ssl.tcp", entry.getValue());
                } else {
                    expanded.put(newProto, entry.getValue());
                }
            }
        }
        return expanded;
    }

    private void notifyError(String msg, Throwable cause) {
        eventPublisher.notifyListeners(new RemotingErrorEvent(new RemoteTransportException(msg, cause)));
    }

    @Override
    public void send(Object message, ActorRef sender, RemoteActorRef recipient) {
        ActorRef manager = this.endpointManager;
        if (manager == null) {
            throw new RemoteTransportExceptionNoStackTrace(
                    "Attempted to send remote message but Remoting is not running.", null);
        }
        Optional<ActorRef> senderOpt = (sender == null || sender == ActorRef.noSender)
                ? Optional.empty()
                : Optional.of(sender);
        manager.tell(
                new EndpointManager.Send(message, senderOpt, recipient),
                senderOpt.orElse(ActorRef.noSender));
    }

    /**
     * 向传输驱动异步派发管理命令并等待确认。
     *
     * @param cmd 管理命令
     * @return 命令是否被处理
     */
    public CompletionStage<Boolean> managementCommand(Object cmd) {
        ActorRef manager = this.endpointManager;
        if (manager == null) {
            throw new RemoteTransportExceptionNoStackTrace(
                    "Attempted to send management command but Remoting is not running.", null);
        }
        RemoteSettings settings = provider.remoteSettings();
        return Patterns.ask(manager, new EndpointManager.ManagementCommand(cmd), settings.CommandAckTimeout)
                .thenApply(rsp -> {
                    if (rsp instanceof EndpointManager.ManagementCommandAck(boolean status)) {
                        return status;
                    }
                    throw new IllegalArgumentException("Unexpected response type: " + rsp.getClass());
                });
    }

    @Override
    public void quarantine(Address address, Optional<Long> uid, String reason) {
        ActorRef manager = this.endpointManager;
        if (manager == null) {
            throw new RemoteTransportExceptionNoStackTrace(
                    "Attempted to quarantine address [" + address + "] with UID [" + uid + "] but Remoting is not running",
                    null);
        }
        manager.tell(new EndpointManager.Quarantine(address, uid), ActorRef.noSender);
    }

    /** 返回各协议 scheme 底层实际绑定监听地址映射。 */
    public Map<String, Set<Address>> boundAddresses() {
        Map<String, Set<Address>> out = new HashMap<>();
        for (Map.Entry<String, Set<EndpointManager.TransportAddress>> entry : transportMapping.entrySet()) {
            Set<Address> set = new HashSet<>();
            for (EndpointManager.TransportAddress ta : entry.getValue()) {
                Address b = ta.transport().boundAddress();
                if (b != null) {
                    set.add(b);
                }
            }
            out.put(entry.getKey(), Collections.unmodifiableSet(set));
        }
        return Collections.unmodifiableMap(out);
    }

    @Override
    public synchronized CompletionStage<Done> shutdown() {
        ActorRef manager = this.endpointManager;
        if (manager == null) {
            log.warning("Remoting is not running. Ignoring shutdown attempt.");
            return CompletableFuture.completedFuture(Done.getInstance());
        }
        RemoteSettings settings = provider.remoteSettings();
        return Patterns.ask(manager, EndpointManager.ShutdownAndFlush.INSTANCE, settings.ShutdownTimeout)
                .handle((rsp, err) -> {
                    if (err != null) {
                        notifyError("Failure during shutdown of remoting.", err);
                    } else if (rsp instanceof Boolean flushSuccessful && !flushSuccessful) {
                        log.warning(
                                "Shutdown finished, but flushing might not have been successful and some messages might have been dropped. "
                                        + "Increase tapio.remote.classic.flush-wait-on-shutdown to a larger value to avoid this.");
                    }
                    this.endpointManager = null;
                    eventPublisher.notifyListeners(RemotingShutdownEvent.INSTANCE);
                    return Done.getInstance();
                });
    }
}
