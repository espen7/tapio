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

import com.typesafe.config.Config;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorInitializationException;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.OneForOneStrategy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.SupervisorStrategy;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.annotation.InternalStableApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.event.LoggingAdapter;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.remote.transport.AssociationHandle;
import io.github.espen7.tapio.remote.transport.TapioPduCodec;
import io.github.espen7.tapio.remote.transport.TapioProtocolHandle;
import io.github.espen7.tapio.remote.transport.TapioProtocolSettings;
import io.github.espen7.tapio.remote.transport.TapioProtocolTransport;
import io.github.espen7.tapio.remote.transport.Transport;
import io.github.espen7.tapio.util.NonFatal;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * INTERNAL API：管理出站/入站远程端点生命周期、传输监听、可靠投递父子监督、
 * 门控策略（Gated）与隔离策略（Quarantined）的核心监督 Actor。
 */
@InternalApi
public final class EndpointManager extends AbstractActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    /** {@link Remoting} 与 {@link EndpointManager} 之间的控制命令契约。 */
    public sealed interface RemotingCommand extends NoSerializationVerificationNeeded
            permits Listen, StartupFinished, ShutdownAndFlush, Send, Quarantine, ManagementCommand {
    }

    /** 通知开始监听配置的所有传输驱动。 */
    public record Listen(
            CompletableFuture<List<TransportAddress>> addressesPromise) implements RemotingCommand {
    }

    /** 传输与监听地址绑定描述。 */
    public record TransportAddress(TapioProtocolTransport transport, Address address) {
    }

    /** 通知启动完成、切换到正常运行状态。 */
    public static final class StartupFinished implements RemotingCommand {
        public static final StartupFinished INSTANCE = new StartupFinished();

        private StartupFinished() {
        }
    }

    /** 通知刷新全部活跃端点后有序关闭传输层。 */
    public static final class ShutdownAndFlush implements RemotingCommand {
        public static final ShutdownAndFlush INSTANCE = new ShutdownAndFlush();

        private ShutdownAndFlush() {
        }
    }

    /** 远程消息发送命令，支持携带系统消息顺序号。 */
    @InternalStableApi
    public record Send(
            Object message,
            Optional<ActorRef> senderOption,
            RemoteActorRef recipient,
            Optional<SeqNo> seqOpt) implements RemotingCommand, HasSequenceNumber {

        public Send(Object message, Optional<ActorRef> senderOption, RemoteActorRef recipient) {
            this(message, senderOption, recipient, Optional.empty());
        }

        /** 返回附带指定顺序号的新发送命令。 */
        public Send withSeq(SeqNo seq) {
            return new Send(message, senderOption, recipient, Optional.of(seq));
        }

        /** 返回清除顺序号后的副本（供写入死信时使用）。 */
        public Send withoutSeq() {
            return new Send(message, senderOption, recipient, Optional.empty());
        }

        @Override
        public SeqNo seq() {
            return seqOpt.orElseThrow();
        }

        @Override
        public String toString() {
            return "Remote message " + senderOption + " -> " + recipient;
        }
    }

    /** 隔离指定远端节点与可选 UID 的命令。 */
    public record Quarantine(Address remoteAddress, Optional<Long> uid) implements RemotingCommand {
    }

    /** 透传底层传输管理命令。 */
    public record ManagementCommand(Object cmd) implements RemotingCommand {
    }

    /** 传输管理命令执行确认响应。 */
    public record ManagementCommandAck(boolean status) {
    }

    private static final class Prune implements NoSerializationVerificationNeeded {
        private static final Prune INSTANCE = new Prune();

        private Prune() {
        }
    }

    private record ListenTuple(
            TapioProtocolTransport transport,
            Address listenAddress,
            CompletableFuture<Transport.AssociationEventListener> listenerPromise) {
    }

    private record ListensResult(
            CompletableFuture<List<TransportAddress>> addressesPromise,
            List<ListenTuple> results) implements NoSerializationVerificationNeeded {
    }

    private record ListensFailure(
            CompletableFuture<List<TransportAddress>> addressesPromise,
            Throwable cause) implements NoSerializationVerificationNeeded {
    }

    /** 本地与远端规范地址对，用作可靠接收重排状态键。 */
    public record Link(Address localAddress, Address remoteAddress) {
    }

    /** 跨端点重启复用的系统消息接收重排状态快照。 */
    public record ResendState(long uid, AckedReceiveBuffer<TapioPduCodec.DecodedMessage> buffer) {
    }

    /** 端点出站策略密封层次。 */
    public sealed interface EndpointPolicy permits Pass, Gated, Quarantined {
        /** 是否为故障或隔离墓碑标记而非活跃端点。 */
        boolean isTombstone();
    }

    /** 允许通过活跃写端点派发消息。 */
    public record Pass(ActorRef endpoint, Optional<Long> uid) implements EndpointPolicy {
        @Override
        public boolean isTombstone() {
            return false;
        }
    }

    /** 临时门控墓碑（截止时间纳秒值）。 */
    public record Gated(long deadlineNanos) implements EndpointPolicy {
        @Override
        public boolean isTombstone() {
            return true;
        }

        public boolean isOverdue() {
            return System.nanoTime() - deadlineNanos >= 0L;
        }
    }

    /** 隔离墓碑，携带被隔离 UID 与过期清理时间。 */
    public record Quarantined(long uid, long deadlineNanos) implements EndpointPolicy {
        @Override
        public boolean isTombstone() {
            return true;
        }

        public boolean hasTimeLeft() {
            return System.nanoTime() - deadlineNanos < 0L;
        }
    }

    private record ResumableReader(ActorRef writer, Address remoteAddress, long uid) {
    }

    private record RefuseEntry(long uid, long deadlineNanos) {
        boolean hasTimeLeft() {
            return System.nanoTime() - deadlineNanos < 0L;
        }
    }

    /**
     * 仅在 {@link EndpointManager} 单 Actor 线程内使用的纯本地注册表（无外部并发集合）。
     */
    public static final class EndpointRegistry {
        private final Map<Address, RefuseEntry> addressToRefuseUid = new HashMap<>();
        private final Map<Address, RefuseEntry> addressToStaleUid = new HashMap<>();
        private final Map<Address, EndpointPolicy> addressToWritable = new HashMap<>();
        private final Map<ActorRef, Address> writableToAddress = new HashMap<>();
        private final Map<Address, ReadOnlyEntry> addressToReadonly = new HashMap<>();
        private final Map<ActorRef, Address> readonlyToAddress = new HashMap<>();

        /** 只读端点记录。 */
        public record ReadOnlyEntry(ActorRef endpoint, long uid) {
        }

        /** 注册活跃可写端点。 */
        public ActorRef registerWritableEndpoint(Address address, Optional<Long> uid, ActorRef endpoint) {
            EndpointPolicy existing = addressToWritable.get(address);
            if (existing instanceof Pass(ActorRef ep, Optional<Long> ignored)) {
                throw new IllegalArgumentException(
                        "Attempting to overwrite existing endpoint [" + ep + "] with [" + endpoint + "]");
            }
            addressToWritable.put(address, new Pass(endpoint, uid));
            writableToAddress.put(endpoint, address);
            return endpoint;
        }

        /** 在可写端点获得远端 UID 后补写 UID。 */
        public void registerWritableEndpointUid(Address remoteAddress, long uid) {
            if (addressToWritable.get(remoteAddress) instanceof Pass(ActorRef ep, Optional<Long> ignored)) {
                addressToWritable.put(remoteAddress, new Pass(ep, Optional.of(uid)));
            }
        }

        /** 记录需拒绝的远端 UID 及保留期限。 */
        public void registerWritableEndpointRefuseUid(Address remoteAddress, long refuseUid, Duration duration) {
            addressToRefuseUid.put(remoteAddress, new RefuseEntry(refuseUid, System.nanoTime() + duration.toNanos()));
            RefuseEntry stale = addressToStaleUid.get(remoteAddress);
            if (stale != null && stale.uid() == refuseUid) {
                addressToStaleUid.remove(remoteAddress);
            }
        }

        /** 记录被新 UID 取代的过期远端 UID，不覆盖显式隔离记录。 */
        public void registerStaleUid(Address remoteAddress, long staleUid, Duration duration) {
            if (!isQuarantined(remoteAddress, staleUid)) {
                addressToStaleUid.put(remoteAddress, new RefuseEntry(staleUid, System.nanoTime() + duration.toNanos()));
            }
        }

        /** 判断指定地址与 UID 是否为已被新 incarnation 取代的过期 UID。 */
        public boolean isStaleUid(Address address, long uid) {
            if (isQuarantined(address, uid)) {
                return false;
            }
            RefuseEntry entry = addressToStaleUid.get(address);
            return entry != null && entry.uid() == uid;
        }

        /** 注册只读端点。 */
        public ActorRef registerReadOnlyEndpoint(Address address, ActorRef endpoint, long uid) {
            addressToReadonly.put(address, new ReadOnlyEntry(endpoint, uid));
            readonlyToAddress.put(endpoint, address);
            return endpoint;
        }

        /** 注销终止的端点；若已有墓碑策略则保留墓碑。 */
        public void unregisterEndpoint(ActorRef endpoint) {
            if (isWritable(endpoint)) {
                Address address = writableToAddress.remove(endpoint);
                EndpointPolicy policy = addressToWritable.get(address);
                if (policy == null || !policy.isTombstone()) {
                    addressToWritable.remove(address);
                }
            } else if (isReadOnly(endpoint)) {
                Address address = readonlyToAddress.remove(endpoint);
                addressToReadonly.remove(address);
            }
        }

        public Optional<Address> addressForWriter(ActorRef writer) {
            return Optional.ofNullable(writableToAddress.get(writer));
        }

        public Optional<EndpointPolicy> writableEndpointWithPolicyFor(Address address) {
            return Optional.ofNullable(addressToWritable.get(address));
        }

        public boolean hasWritableEndpointFor(Address address) {
            return addressToWritable.get(address) instanceof Pass;
        }

        public Optional<ReadOnlyEntry> readOnlyEndpointFor(Address address) {
            return Optional.ofNullable(addressToReadonly.get(address));
        }

        public boolean isWritable(ActorRef endpoint) {
            return writableToAddress.containsKey(endpoint);
        }

        public boolean isReadOnly(ActorRef endpoint) {
            return readonlyToAddress.containsKey(endpoint);
        }

        public boolean isQuarantined(Address address, long uid) {
            if (addressToWritable.get(address) instanceof Quarantined q && q.uid() == uid) {
                return true;
            }
            RefuseEntry entry = addressToRefuseUid.get(address);
            return entry != null && entry.uid() == uid;
        }

        public Optional<Long> refuseUid(Address address) {
            if (addressToWritable.get(address) instanceof Quarantined q) {
                return Optional.of(q.uid());
            }
            RefuseEntry entry = addressToRefuseUid.get(address);
            return entry == null ? Optional.empty() : Optional.of(entry.uid());
        }

        /** 将失败端点转换为临时门控墓碑（若已被隔离则保持隔离状态）。 */
        public void markAsFailed(ActorRef endpoint, Duration retryGateClosedFor) {
            long deadline = System.nanoTime() + retryGateClosedFor.toNanos();
            if (isWritable(endpoint)) {
                Address address = writableToAddress.get(endpoint);
                EndpointPolicy current = addressToWritable.get(address);
                if (current instanceof Quarantined || current instanceof Gated) {
                    return;
                }
                addressToWritable.put(address, new Gated(deadline));
                writableToAddress.remove(endpoint);
            } else if (isReadOnly(endpoint)) {
                Address address = readonlyToAddress.remove(endpoint);
                addressToReadonly.remove(address);
            }
        }

        /** 将指定地址与 UID 标记为隔离并同步写入拒收表。 */
        public void markAsQuarantined(Address address, long uid, Duration quarantineDuration) {
            long deadline = System.nanoTime() + quarantineDuration.toNanos();
            addressToWritable.put(address, new Quarantined(uid, deadline));
            addressToRefuseUid.put(address, new RefuseEntry(uid, deadline));
            RefuseEntry stale = addressToStaleUid.get(address);
            if (stale != null && stale.uid() == uid) {
                addressToStaleUid.remove(address);
            }
        }

        public void removePolicy(Address address) {
            addressToWritable.remove(address);
        }

        public List<ActorRef> allEndpoints() {
            List<ActorRef> all = new ArrayList<>(writableToAddress.size() + readonlyToAddress.size());
            all.addAll(writableToAddress.keySet());
            all.addAll(readonlyToAddress.keySet());
            return all;
        }

        /** 清理已到期的 Gated、Quarantined、拒收 UID 与过期 UID 记录。 */
        public void prune() {
            addressToWritable.entrySet().removeIf(entry -> switch (entry.getValue()) {
                case Gated g -> g.isOverdue();
                case Quarantined q -> !q.hasTimeLeft();
                case Pass ignored -> false;
            });
            addressToRefuseUid.entrySet().removeIf(entry -> !entry.getValue().hasTimeLeft());
            addressToStaleUid.entrySet().removeIf(entry -> !entry.getValue().hasTimeLeft());
        }
    }

    /**
     * 创建 {@link EndpointManager} 的 {@link Props}。
     */
    public static Props props(Config conf, LoggingAdapter log) {
        return Props.create(EndpointManager.class, () -> new EndpointManager(conf, log));
    }

    private final Config conf;
    private final LoggingAdapter log;
    private final RemoteSettings settings;
    private final ExtendedActorSystem extendedSystem;
    private final AtomicLong endpointId = new AtomicLong(0L);
    private final EventPublisher eventPublisher;
    private final EndpointRegistry endpoints = new EndpointRegistry();
    private final ConcurrentHashMap<Link, ResendState> receiveBuffers = new ConcurrentHashMap<>();
    private final Cancellable pruneTimerCancellable;

    private final Map<Address, TapioProtocolTransport> transportMapping = new HashMap<>();
    private final Map<ActorRef, TapioProtocolHandle> pendingReadHandoffs = new HashMap<>();
    private final Map<ActorRef, ResumableReader> readOnlyReaderResumptions = new HashMap<>();
    private final Map<ActorRef, TapioProtocolHandle> readOnlyEndpointHandles = new HashMap<>();
    private final Map<ActorRef, List<Transport.InboundAssociation>> stashedInbound = new HashMap<>();
    private boolean normalShutdown = false;

    private EndpointManager(Config conf, LoggingAdapter log) {
        this.conf = conf;
        this.log = log;
        this.settings = new RemoteSettings(conf);
        this.extendedSystem = (ExtendedActorSystem) getContext().system();
        this.eventPublisher = new EventPublisher(getContext().system(), log, settings.RemoteLifecycleEventsLogLevel);
        Duration doubled = settings.RetryGateClosedFor.multipliedBy(2);
        Duration pruneInterval = minDuration(maxDuration(doubled, Duration.ofSeconds(1)), Duration.ofSeconds(10));
        this.pruneTimerCancellable = getContext().system().scheduler().scheduleWithFixedDelay(
                pruneInterval,
                pruneInterval,
                getSelf(),
                Prune.INSTANCE,
                getContext().dispatcher(),
                getSelf());
    }

    private static Duration maxDuration(Duration a, Duration b) {
        return a.compareTo(b) >= 0 ? a : b;
    }

    private static Duration minDuration(Duration a, Duration b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    static Address canonicalAddress(Address addr) {
        String proto = addr.protocol();
        int dot = proto.indexOf('.');
        if (dot > 0) {
            return new Address(proto.substring(0, dot), addr.system(), addr.host(), addr.port());
        }
        return addr;
    }

    @Override
    public SupervisorStrategy supervisorStrategy() {
        return new OneForOneStrategy(false, cause -> {
            if (cause instanceof InvalidAssociation ia) {
                keepQuarantinedOr(ia.remoteAddress(), () -> {
                    String causedBy = cause.getCause() == null ? "" : "Caused by: [" + cause.getCause().getMessage() + "]";
                    log.warning(
                            "Tried to associate with unreachable remote address [{}]. Address is now gated for {} ms, "
                                    + "all messages to this address will be delivered to dead letters. Reason: [{}] {}",
                            ia.remoteAddress(), settings.RetryGateClosedFor.toMillis(), cause.getMessage(), causedBy);
                    endpoints.markAsFailed(getSender(), settings.RetryGateClosedFor);
                });
                if (ia.disassociationInfo().isPresent()
                        && ia.disassociationInfo().get() instanceof AssociationHandle.Quarantined) {
                    getContext().system().eventStream().publish(
                            new ThisActorSystemQuarantinedEvent(ia.localAddress(), ia.remoteAddress()));
                }
                return SupervisorStrategy.Directive.Stop;
            }
            if (cause instanceof ShutDownAssociation sda) {
                keepQuarantinedOr(sda.remoteAddress(), () -> {
                    log.debug(
                            "Remote system with address [{}] has shut down. Address is now gated for {} ms, "
                                    + "all messages to this address will be delivered to dead letters.",
                            sda.remoteAddress(), settings.RetryGateClosedFor.toMillis());
                    endpoints.markAsFailed(getSender(), settings.RetryGateClosedFor);
                });
                return SupervisorStrategy.Directive.Stop;
            }
            if (cause instanceof HopelessAssociation hopeless) {
                return handleHopeless(hopeless);
            }
            if (cause instanceof ActorInitializationException init
                    && init.getCause() instanceof HopelessAssociation hopeless) {
                return handleHopeless(hopeless);
            }
            if (!NonFatal.apply(cause)) {
                return SupervisorStrategy.Directive.Escalate;
            }
            if (!(cause instanceof EndpointDisassociatedException || cause instanceof EndpointAssociationException)) {
                log.error(cause, "{}", cause.getMessage());
            }
            endpoints.markAsFailed(getSender(), settings.RetryGateClosedFor);
            return SupervisorStrategy.Directive.Stop;
        });
    }

    private SupervisorStrategy.Directive handleHopeless(HopelessAssociation hopeless) {
        if (hopeless.uid().isPresent()) {
            long uid = hopeless.uid().get();
            log.error(hopeless.detailCause(),
                    "Association to [{}] with UID [{}] irrecoverably failed. Quarantining address.",
                    hopeless.remoteAddress(), uid);
            endpoints.markAsQuarantined(hopeless.remoteAddress(), uid, settings.QuarantineDuration);
            eventPublisher.notifyListeners(new QuarantinedEvent(hopeless.remoteAddress(), uid));
            return SupervisorStrategy.Directive.Stop;
        }
        keepQuarantinedOr(hopeless.remoteAddress(), () -> {
            log.warning(
                    "Association to [{}] with unknown UID is irrecoverably failed. "
                            + "Address cannot be quarantined without knowing the UID, gating instead for {} ms.",
                    hopeless.remoteAddress(), settings.RetryGateClosedFor.toMillis());
            endpoints.markAsFailed(getSender(), settings.RetryGateClosedFor);
        });
        return SupervisorStrategy.Directive.Stop;
    }

    private void keepQuarantinedOr(Address remoteAddress, Runnable body) {
        Optional<Long> refuseUid = endpoints.refuseUid(remoteAddress);
        if (refuseUid.isPresent()) {
            log.info(
                    "Quarantined address [{}] is still unreachable or has not been restarted. Keeping it quarantined.",
                    remoteAddress);
            endpoints.markAsQuarantined(remoteAddress, refuseUid.get(), settings.QuarantineDuration);
        } else {
            body.run();
        }
    }

    @Override
    public void postStop() {
        pruneTimerCancellable.cancel();
        for (TapioProtocolHandle h : pendingReadHandoffs.values()) {
            h.disassociate(AssociationHandle.Shutdown.INSTANCE, log);
        }
        if (!normalShutdown) {
            log.error("Remoting system has been terminated abrubtly. Attempting to shut down transports");
            for (TapioProtocolTransport t : new LinkedHashSet<>(transportMapping.values())) {
                t.shutdown();
            }
        }
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Listen.class, l -> Patterns.pipe(
                        listens()
                                .<Object>thenApply(results -> new ListensResult(l.addressesPromise(), results))
                                .exceptionally(err -> new ListensFailure(l.addressesPromise(), unwrap(err))),
                        getContext().dispatcher()).to(getSelf()))
                .match(ListensResult.class, res -> {
                    transportMapping.clear();
                    List<TransportAddress> exposed = new ArrayList<>(res.results().size());
                    for (ListenTuple tuple : res.results()) {
                        Address canonical = canonicalAddress(tuple.listenAddress());
                        if (transportMapping.containsKey(tuple.listenAddress())
                                || transportMapping.containsKey(canonical)) {
                            throw new RemoteTransportException(
                                    "There are more than one transports listening on local address ["
                                            + tuple.listenAddress() + "]",
                                    null);
                        }
                        transportMapping.put(tuple.listenAddress(), tuple.transport());
                        transportMapping.put(canonical, tuple.transport());
                        tuple.listenerPromise().complete(new Transport.ActorAssociationEventListener(getSelf()));
                        exposed.add(new TransportAddress(tuple.transport(), canonical));
                    }
                    res.addressesPromise().complete(List.copyOf(exposed));
                })
                .match(ListensFailure.class, fail -> fail.addressesPromise().completeExceptionally(fail.cause()))
                .match(Transport.InboundAssociation.class, ia -> getContext().system().scheduler().scheduleOnce(
                        Duration.ofMillis(10), getSelf(), ia, getContext().dispatcher(), getSelf()))
                .match(ManagementCommand.class,
                        ignored -> getSender().tell(new ManagementCommandAck(false), getSelf()))
                .match(StartupFinished.class, ignored -> getContext().become(accepting()))
                .match(ShutdownAndFlush.class, ignored -> {
                    getSender().tell(true, getSelf());
                    getContext().stop(getSelf());
                })
                .build();
    }

    private Receive accepting() {
        return receiveBuilder()
                .match(ManagementCommand.class, mc -> {
                    List<TapioProtocolTransport> uniqueTransports =
                            new ArrayList<>(new LinkedHashSet<>(transportMapping.values()));
                    CompletableFuture<Boolean> combined = CompletableFuture.completedFuture(true);
                    for (TapioProtocolTransport t : uniqueTransports) {
                        combined = combined.thenCombine(t.managementCommand(mc.cmd()), (a, b) -> a && b);
                    }
                    Patterns.pipe(
                                    combined.thenApply(ManagementCommandAck::new),
                                    getContext().dispatcher())
                            .to(getSender());
                })
                .match(Quarantine.class, q -> handleQuarantine(canonicalAddress(q.remoteAddress()), q.uid()))
                .match(Send.class, this::handleSend)
                .match(Transport.InboundAssociation.class,
                        ia -> ia.association() instanceof TapioProtocolHandle,
                        ia -> handleInboundAssociation(ia, false))
                .match(EndpointWriter.StoppedReading.class, sr ->
                        acceptPendingReader(sr.writer(), Optional.of(sr.writer())))
                .match(Terminated.class, t -> {
                    ActorRef endpoint = t.actor();
                    if (pendingReadHandoffs.containsKey(endpoint)) {
                        endpoints.unregisterEndpoint(endpoint);
                    }
                    if (!acceptPendingReader(endpoint, Optional.empty())) {
                        resumeReadingIfNeeded(endpoint);
                        endpoints.unregisterEndpoint(endpoint);
                    }
                    handleStashedInbound(endpoint, false);
                })
                .match(EndpointWriter.TookOver.class,
                        to -> completePendingReaderTakeOver(to.writer(), to.handle()))
                .match(ReliableDeliverySupervisor.GotUid.class, g -> {
                    Address remoteAddr = canonicalAddress(g.remoteAddress());
                    Optional<Long> refuseUidOpt = endpoints.refuseUid(remoteAddr);
                    Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(remoteAddr);
                    if (policy.isPresent() && policy.get() instanceof Pass(ActorRef ep, Optional<Long> ignored)) {
                        if (refuseUidOpt.isPresent() && refuseUidOpt.get() == g.uid()) {
                            TapioProtocolHandle pending = pendingReadHandoffs.remove(ep);
                            if (pending != null) {
                                pending.disassociate(AssociationHandle.Quarantined.INSTANCE, log);
                            }
                            endpoints.markAsQuarantined(remoteAddr, g.uid(), settings.QuarantineDuration);
                            eventPublisher.notifyListeners(new QuarantinedEvent(remoteAddr, g.uid()));
                            getContext().stop(ep);
                        } else {
                            endpoints.registerWritableEndpointUid(remoteAddr, g.uid());
                        }
                        handleStashedInbound(getSender(), false);
                    }
                })
                .match(ReliableDeliverySupervisor.Idle.class,
                        ignored -> handleStashedInbound(getSender(), true))
                .match(Prune.class, ignored -> endpoints.prune())
                .match(ShutdownAndFlush.class, ignored -> handleShutdownAndFlush())
                .build();
    }

    private Receive flushing() {
        return receiveBuilder()
                .match(Send.class, s -> extendedSystem.deadLetters().tell(s, getSender()))
                .match(Transport.InboundAssociation.class, ia -> {
                    if (ia.association() instanceof TapioProtocolHandle h) {
                        h.disassociate(AssociationHandle.Shutdown.INSTANCE, log);
                    }
                })
                .match(Terminated.class, ignored -> { })
                .build();
    }

    private void handleShutdownAndFlush() {
        List<ActorRef> allEndpoints = endpoints.allEndpoints();
        CompletableFuture<Boolean> flushStatus = shutdownEndpoints(allEndpoints);
        List<TapioProtocolTransport> uniqueTransports =
                new ArrayList<>(new LinkedHashSet<>(transportMapping.values()));
        CompletableFuture<Boolean> shutdownFuture = flushStatus.thenCompose(flushOk ->
                shutdownTransports(uniqueTransports).thenApply(stopOk -> flushOk && stopOk));
        Patterns.pipe(shutdownFuture, getContext().dispatcher()).to(getSender());

        for (TapioProtocolHandle h : pendingReadHandoffs.values()) {
            h.disassociate(AssociationHandle.Shutdown.INSTANCE, log);
        }
        this.normalShutdown = true;
        getContext().become(flushing());
    }

    private CompletableFuture<Boolean> shutdownEndpoints(List<ActorRef> eps) {
        if (eps.isEmpty()) {
            return CompletableFuture.completedFuture(true);
        }
        List<CompletableFuture<Boolean>> futures = new ArrayList<>(eps.size());
        for (ActorRef ep : eps) {
            futures.add(Patterns.gracefulStop(ep, settings.FlushWait, EndpointWriter.FlushAndStop.INSTANCE)
                    .exceptionally(ignored -> false)
                    .toCompletableFuture());
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> futures.stream().allMatch(CompletableFuture::join));
    }

    private CompletableFuture<Boolean> shutdownTransports(List<TapioProtocolTransport> transports) {
        if (transports.isEmpty()) {
            return CompletableFuture.completedFuture(true);
        }
        List<CompletableFuture<Boolean>> futures = new ArrayList<>(transports.size());
        for (TapioProtocolTransport t : transports) {
            futures.add(t.shutdown().exceptionally(ignored -> false).toCompletableFuture());
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> futures.stream().allMatch(CompletableFuture::join));
    }

    private void handleQuarantine(Address address, Optional<Long> uidToQuarantineOption) {
        Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(address);
        if (policy.isPresent() && policy.get() instanceof Pass(ActorRef endpoint, Optional<Long> uidOption)) {
            if (uidToQuarantineOption.isEmpty()) {
                getContext().stop(endpoint);
                log.warning(
                        "Association to [{}] with unknown UID is reported as quarantined, but address cannot be "
                                + "quarantined without knowing the UID, gating instead for {} ms.",
                        address, settings.RetryGateClosedFor.toMillis());
                endpoints.markAsFailed(endpoint, settings.RetryGateClosedFor);
            } else {
                long qUid = uidToQuarantineOption.get();
                if (uidOption.isPresent() && uidOption.get() == qUid) {
                    endpoints.markAsQuarantined(address, qUid, settings.QuarantineDuration);
                    eventPublisher.notifyListeners(new QuarantinedEvent(address, qUid));
                    getContext().stop(endpoint);
                } else if (uidOption.isEmpty()
                        && !endpoints.refuseUid(address).map(u -> u == qUid).orElse(false)) {
                    endpoints.registerWritableEndpointRefuseUid(address, qUid, settings.QuarantineDuration);
                }
            }
        } else if (policy.isPresent()
                && policy.get() instanceof Quarantined(long uid, long ignored)
                && uidToQuarantineOption.isPresent()
                && uid == uidToQuarantineOption.get()) {
            return;
        } else if (uidToQuarantineOption.isPresent()) {
            long qUid = uidToQuarantineOption.get();
            endpoints.markAsQuarantined(address, qUid, settings.QuarantineDuration);
            eventPublisher.notifyListeners(new QuarantinedEvent(address, qUid));
        }

        Optional<EndpointRegistry.ReadOnlyEntry> ro = endpoints.readOnlyEndpointFor(address);
        if (ro.isPresent()) {
            if (uidToQuarantineOption.isEmpty() || uidToQuarantineOption.get() == ro.get().uid()) {
                getContext().stop(ro.get().endpoint());
            }
        }

        Iterator<Map.Entry<ActorRef, TapioProtocolHandle>> pendingIt = pendingReadHandoffs.entrySet().iterator();
        while (pendingIt.hasNext()) {
            Map.Entry<ActorRef, TapioProtocolHandle> entry = pendingIt.next();
            if (matchesQuarantine(entry.getValue(), address, uidToQuarantineOption)) {
                entry.getValue().disassociate("the pending handle was quarantined", log);
                getContext().stop(entry.getKey());
                pendingIt.remove();
            }
        }

        for (Map.Entry<ActorRef, List<Transport.InboundAssociation>> entry : stashedInbound.entrySet()) {
            entry.getValue().removeIf(assoc -> {
                TapioProtocolHandle h = (TapioProtocolHandle) assoc.association();
                boolean drop = matchesQuarantine(h, address, uidToQuarantineOption);
                if (drop) {
                    h.disassociate("the stashed inbound handle was quarantined", log);
                }
                return drop;
            });
        }
    }

    private static boolean matchesQuarantine(
            TapioProtocolHandle handle, Address address, Optional<Long> uidOpt) {
        return canonicalAddress(handle.remoteAddress()).equals(address)
                && uidOpt.map(u -> u == handle.handshakeInfo().uid()).orElse(true);
    }

    private void handleSend(Send s) {
        Address recipientAddress = canonicalAddress(s.recipient().path().address());
        Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(recipientAddress);
        if (policy.isEmpty()) {
            createAndRegisterWritingEndpoint(recipientAddress, s.recipient()).tell(s, getSender());
            return;
        }
        switch (policy.get()) {
            case Pass p -> p.endpoint().tell(s, getSender());
            case Gated g -> {
                if (g.isOverdue()) {
                    createAndRegisterWritingEndpoint(recipientAddress, s.recipient()).tell(s, getSender());
                } else {
                    extendedSystem.deadLetters().tell(s, getSender());
                }
            }
            case Quarantined ignored ->
                    createAndRegisterWritingEndpoint(recipientAddress, s.recipient()).tell(s, getSender());
        }
    }

    private ActorRef createAndRegisterWritingEndpoint(Address recipientAddress, RemoteActorRef recipientRef) {
        Address localAddr = canonicalAddress(recipientRef.localAddressToUse());
        TapioProtocolTransport transport = transportMapping.get(localAddr);
        return endpoints.registerWritableEndpoint(
                recipientAddress,
                Optional.empty(),
                createEndpoint(recipientAddress, localAddr, transport, settings, Optional.empty(), true));
    }

    private void handleStashedInbound(ActorRef endpoint, boolean writerIsIdle) {
        List<Transport.InboundAssociation> stashed = stashedInbound.remove(endpoint);
        if (stashed != null) {
            for (Transport.InboundAssociation ia : stashed) {
                handleInboundAssociation(ia, writerIsIdle);
            }
        }
    }

    private void handleInboundAssociation(Transport.InboundAssociation ia, boolean writerIsIdle) {
        if (!(ia.association() instanceof TapioProtocolHandle handle)) {
            return;
        }
        Address remoteAddr = canonicalAddress(handle.remoteAddress());
        long inboundUid = handle.handshakeInfo().uid();
        if (endpoints.isQuarantined(remoteAddr, inboundUid)) {
            handle.disassociate(AssociationHandle.Quarantined.INSTANCE, log);
            return;
        }
        if (endpoints.isStaleUid(remoteAddr, inboundUid)) {
            log.info("Rejecting inbound association from [{}] with stale UID [{}]", remoteAddr, inboundUid);
            handle.disassociate(AssociationHandle.Unknown.INSTANCE, log);
            return;
        }
        Optional<EndpointRegistry.ReadOnlyEntry> ro = endpoints.readOnlyEndpointFor(remoteAddr);
        if (ro.isPresent()) {
            ActorRef endpoint = ro.get().endpoint();
            long existingRoUid = ro.get().uid();
            if (existingRoUid != inboundUid) {
                endpoints.registerStaleUid(remoteAddr, existingRoUid, settings.QuarantineDuration);
            }
            TapioProtocolHandle previousPending = pendingReadHandoffs.get(endpoint);
            if (previousPending != null) {
                previousPending.disassociate("the existing readOnly association was replaced by a new incoming one", log);
            }
            TapioProtocolHandle previousHandle = readOnlyEndpointHandles.get(endpoint);
            if (previousHandle != null) {
                handle.setInboundMessageDispatched(previousHandle.inboundMessageDispatched());
                readOnlyEndpointHandles.put(endpoint, handle);
            }
            pendingReadHandoffs.put(endpoint, handle);
            endpoint.tell(new EndpointWriter.TakeOver(handle, getSelf()), getSelf());
            Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(remoteAddr);
            if (policy.isPresent() && policy.get() instanceof Pass p) {
                p.endpoint().tell(ReliableDeliverySupervisor.Ungate.INSTANCE, getSelf());
            }
            return;
        }

        Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(remoteAddr);
        if (policy.isPresent() && policy.get() instanceof Pass(ActorRef ep, Optional<Long> uidOpt)) {
            if (uidOpt.isEmpty()) {
                if (!writerIsIdle) {
                    ep.tell(ReliableDeliverySupervisor.IsIdle.INSTANCE, getSelf());
                    stashedInbound.computeIfAbsent(ep, ignored -> new ArrayList<>()).add(ia);
                } else {
                    createAndRegisterEndpoint(handle);
                }
            } else if (inboundUid == uidOpt.get()) {
                TapioProtocolHandle previousPending = pendingReadHandoffs.get(ep);
                if (previousPending != null) {
                    previousPending.disassociate("the existing writable association was replaced by a new incoming one", log);
                }
                pendingReadHandoffs.put(ep, handle);
                ep.tell(new EndpointWriter.StopReading(ep, getSelf()), getSelf());
                ep.tell(ReliableDeliverySupervisor.Ungate.INSTANCE, getSelf());
            } else {
                getContext().stop(ep);
                endpoints.unregisterEndpoint(ep);
                pendingReadHandoffs.remove(ep);
                endpoints.registerStaleUid(remoteAddr, uidOpt.get(), settings.QuarantineDuration);
                createAndRegisterEndpoint(handle);
            }
        } else {
            createAndRegisterEndpoint(handle);
        }
    }

    private void createAndRegisterEndpoint(TapioProtocolHandle handle) {
        Address localAddr = canonicalAddress(handle.localAddress());
        Address remoteAddr = canonicalAddress(handle.remoteAddress());
        boolean writing = settings.UsePassiveConnections && !endpoints.hasWritableEndpointFor(remoteAddr);
        eventPublisher.notifyListeners(new AssociatedEvent(localAddr, remoteAddr, true));

        ActorRef endpoint = createEndpoint(
                remoteAddr,
                localAddr,
                transportMapping.get(localAddr),
                settings,
                Optional.of(handle),
                writing);

        if (writing) {
            endpoints.registerWritableEndpoint(remoteAddr, Optional.of(handle.handshakeInfo().uid()), endpoint);
        } else {
            endpoints.registerReadOnlyEndpoint(remoteAddr, endpoint, handle.handshakeInfo().uid());
            if (!endpoints.hasWritableEndpointFor(remoteAddr)) {
                endpoints.removePolicy(remoteAddr);
            }
        }
    }

    private CompletableFuture<List<ListenTuple>> listens() {
        List<TapioProtocolTransport> transports = new ArrayList<>(settings.Transports.size());
        TapioProtocolSettings protoSettings = new TapioProtocolSettings(conf);
        for (RemoteSettings.TransportConfig tc : settings.Transports) {
            Transport driver;
            try {
                driver = extendedSystem.dynamicAccess().createInstanceFor(
                        tc.transportClass(),
                        Transport.class,
                        List.of(Map.entry(ExtendedActorSystem.class, extendedSystem), Map.entry(Config.class, tc.config())));
            } catch (Throwable t) {
                throw new IllegalArgumentException(
                        "Cannot instantiate transport [" + tc.transportClass() + "]. "
                                + "Make sure it extends [io.github.espen7.tapio.remote.transport.Transport] "
                                + "and has constructor with [ExtendedActorSystem] and [Config] parameters",
                        t);
            }
            transports.add(new TapioProtocolTransport(driver, getContext().system(), protoSettings));
        }
        List<CompletableFuture<ListenTuple>> futures = new ArrayList<>(transports.size());
        for (TapioProtocolTransport transport : transports) {
            futures.add(transport.listen().thenApply(
                    lr -> new ListenTuple(transport, lr.listenAddress(), lr.listenerPromise()))
                    .toCompletableFuture());
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> futures.stream().map(CompletableFuture::join).toList());
    }

    private boolean acceptPendingReader(ActorRef takingOverFrom, Optional<ActorRef> resumeReadingFrom) {
        TapioProtocolHandle handle = pendingReadHandoffs.remove(takingOverFrom);
        if (handle == null) {
            return false;
        }
        Address localAddr = canonicalAddress(handle.localAddress());
        Address remoteAddr = canonicalAddress(handle.remoteAddress());
        eventPublisher.notifyListeners(new AssociatedEvent(localAddr, remoteAddr, true));

        ResumableReader inherited = readOnlyReaderResumptions.get(takingOverFrom);
        if (inherited != null && !resumableReaderMatchesHandle(inherited, takingOverFrom, handle)) {
            inherited = null;
        }
        ResumableReader resumableReader = resumeReadingFrom.isPresent()
                ? new ResumableReader(resumeReadingFrom.get(), remoteAddr, handle.handshakeInfo().uid())
                : inherited;
        ActorRef endpoint = createEndpoint(
                remoteAddr,
                localAddr,
                transportMapping.get(localAddr),
                settings,
                Optional.of(handle),
                false);
        endpoints.registerReadOnlyEndpoint(remoteAddr, endpoint, handle.handshakeInfo().uid());
        readOnlyReaderResumptions.remove(takingOverFrom);
        readOnlyEndpointHandles.remove(takingOverFrom);
        if (resumableReader != null) {
            readOnlyReaderResumptions.put(endpoint, resumableReader);
            readOnlyEndpointHandles.put(endpoint, handle);
            log.debug("Registered passive read handoff fallback for [{}] with UID [{}] "
                            + "from writable endpoint [{}] to read-only endpoint [{}]",
                    resumableReader.remoteAddress(), resumableReader.uid(), resumableReader.writer(), endpoint);
        }
        return true;
    }

    private void resumeReadingIfNeeded(ActorRef readOnlyEndpoint) {
        ResumableReader resumable = readOnlyReaderResumptions.remove(readOnlyEndpoint);
        TapioProtocolHandle roHandle = readOnlyEndpointHandles.remove(readOnlyEndpoint);
        if (resumable == null) {
            return;
        }
        Optional<EndpointPolicy> currentPolicy = endpoints.writableEndpointWithPolicyFor(resumable.remoteAddress());
        if (currentPolicy.isPresent()
                && currentPolicy.get() instanceof Pass(ActorRef w, Optional<Long> u)
                && w.equals(resumable.writer())
                && u.isPresent()
                && u.get() == resumable.uid()) {
            boolean dispatched = roHandle == null || roHandle.inboundMessageDispatched().get();
            if (dispatched) {
                log.warning(
                        "Reconnecting outbound endpoint [{}] for [{}] with UID [{}] after passive read-only endpoint [{}] "
                                + "dispatched messages and then stopped, because resuming the original reader could violate message ordering",
                        resumable.writer(), resumable.remoteAddress(), resumable.uid(), readOnlyEndpoint);
                resumable.writer().tell(ReliableDeliverySupervisor.Reconnect.INSTANCE, getSelf());
            } else {
                log.info(
                        "Resuming outbound reader [{}] for [{}] with UID [{}] after passive read-only endpoint [{}] stopped",
                        resumable.writer(), resumable.remoteAddress(), resumable.uid(), readOnlyEndpoint);
                resumable.writer().tell(EndpointWriter.ResumeReading.INSTANCE, getSelf());
            }
        } else {
            log.debug("Not resuming outbound reader [{}] for [{}] with UID [{}] after passive read-only endpoint [{}] stopped",
                    resumable.writer(), resumable.remoteAddress(), resumable.uid(), readOnlyEndpoint);
        }
    }

    private boolean resumableReaderMatchesHandle(
            ResumableReader resumableReader, ActorRef readOnlyEndpoint, TapioProtocolHandle handle) {
        Address remoteAddr = canonicalAddress(handle.remoteAddress());
        boolean matches = resumableReader.remoteAddress().equals(remoteAddr)
                && resumableReader.uid() == handle.handshakeInfo().uid();
        if (!matches && log.isDebugEnabled()) {
            log.debug("Dropping passive read handoff fallback for [{}] with UID [{}] from writable endpoint [{}] "
                            + "because read-only endpoint [{}] now handles [{}] with UID [{}]",
                    resumableReader.remoteAddress(), resumableReader.uid(), resumableReader.writer(),
                    readOnlyEndpoint, remoteAddr, handle.handshakeInfo().uid());
        }
        return matches;
    }

    private void completePendingReaderTakeOver(ActorRef takingOverFrom, TapioProtocolHandle withHandle) {
        TapioProtocolHandle pending = pendingReadHandoffs.get(takingOverFrom);
        if (pending != null && pending.equals(withHandle)) {
            pendingReadHandoffs.remove(takingOverFrom);
            Address remoteAddr = canonicalAddress(withHandle.remoteAddress());
            endpoints.registerReadOnlyEndpoint(remoteAddr, takingOverFrom, withHandle.handshakeInfo().uid());
            ResumableReader resumable = readOnlyReaderResumptions.get(takingOverFrom);
            if (resumable != null && !resumableReaderMatchesHandle(resumable, takingOverFrom, withHandle)) {
                readOnlyReaderResumptions.remove(takingOverFrom);
                readOnlyEndpointHandles.remove(takingOverFrom);
            }
        }
    }

    private ActorRef createEndpoint(
            Address remoteAddress,
            Address localAddress,
            TapioProtocolTransport transport,
            RemoteSettings endpointSettings,
            Optional<TapioProtocolHandle> handleOption,
            boolean writing) {
        if (!transportMapping.containsKey(localAddress) || transport == null) {
            throw new IllegalArgumentException(
                    "Transport mapping is not defined for the address [" + localAddress + "]");
        }
        Optional<Long> refuseUid = endpoints.refuseUid(remoteAddress);
        String encodedRemote = URLEncoder.encode(remoteAddress.toString(), StandardCharsets.UTF_8);
        if (writing) {
            return getContext().watch(getContext().actorOf(
                    RARP.INSTANCE.get(extendedSystem).configureDispatcher(
                            ReliableDeliverySupervisor.props(
                                    handleOption,
                                    localAddress,
                                    remoteAddress,
                                    refuseUid,
                                    transport,
                                    endpointSettings,
                                    receiveBuffers))
                            .withDeploy(Deploy.local),
                    "reliableEndpointWriter-" + encodedRemote + "-" + endpointId.getAndIncrement()));
        }
        return getContext().watch(getContext().actorOf(
                RARP.INSTANCE.get(extendedSystem).configureDispatcher(
                        EndpointWriter.props(
                                handleOption,
                                localAddress,
                                remoteAddress,
                                refuseUid,
                                transport,
                                endpointSettings,
                                receiveBuffers,
                                Optional.empty()))
                        .withDeploy(Deploy.local),
                "endpointWriter-" + encodedRemote + "-" + endpointId.getAndIncrement()));
    }

    private static Throwable unwrap(Throwable err) {
        return err instanceof java.util.concurrent.CompletionException && err.getCause() != null
                ? err.getCause()
                : err;
    }
}
