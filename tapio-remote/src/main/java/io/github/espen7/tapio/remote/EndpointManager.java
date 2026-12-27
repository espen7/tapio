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
        private final Map<Address, RefuseEntry> probeRestoreQuarantinedUid = new HashMap<>();
        private final Map<Address, EndpointPolicy> addressToWritable = new HashMap<>();
        private final Map<ActorRef, Address> writableToAddress = new HashMap<>();
        private final Map<Address, ReadOnlyEntry> addressToReadonly = new HashMap<>();
        private final Map<ActorRef, Address> readonlyToAddress = new HashMap<>();

        /** 只读端点记录。 */
        public record ReadOnlyEntry(ActorRef endpoint, long uid) {
        }

        private void clearOverwrittenWritable(Address address) {
            if (addressToWritable.get(address) instanceof Pass(ActorRef ep, Optional<Long> ignored)) {
                writableToAddress.remove(ep);
            }
        }

        /** 注册活跃可写端点。 */
        public ActorRef registerWritableEndpoint(Address address, Optional<Long> uid, ActorRef endpoint) {
            EndpointPolicy existing = addressToWritable.get(address);
            if (existing instanceof Pass(ActorRef ep, Optional<Long> ignored)) {
                throw new IllegalArgumentException(
                        "Attempting to overwrite existing endpoint [" + ep + "] with [" + endpoint + "]");
            }
            if (uid.isPresent()) {
                probeRestoreQuarantinedUid.remove(address);
            }
            addressToWritable.put(address, new Pass(endpoint, uid));
            writableToAddress.put(endpoint, address);
            return endpoint;
        }

        /** 在可写端点获得远端 UID 后补写 UID。 */
        public void registerWritableEndpointUid(Address remoteAddress, long uid) {
            if (addressToWritable.get(remoteAddress) instanceof Pass(ActorRef ep, Optional<Long> ignored)) {
                addressToWritable.put(remoteAddress, new Pass(ep, Optional.of(uid)));
                probeRestoreQuarantinedUid.remove(remoteAddress);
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
            ReadOnlyEntry existing = addressToReadonly.get(address);
            if (existing != null && !existing.endpoint().equals(endpoint)) {
                readonlyToAddress.remove(existing.endpoint());
            }
            addressToReadonly.put(address, new ReadOnlyEntry(endpoint, uid));
            readonlyToAddress.put(endpoint, address);
            probeRestoreQuarantinedUid.remove(address);
            return endpoint;
        }

        /** 注销终止的端点；若已有墓碑策略或被新端点替换则保留现有映射。 */
        public void unregisterEndpoint(ActorRef endpoint) {
            if (isWritable(endpoint)) {
                Address address = writableToAddress.remove(endpoint);
                EndpointPolicy policy = addressToWritable.get(address);
                if (policy instanceof Pass(ActorRef ep, Optional<Long> ignored) && ep.equals(endpoint)) {
                    addressToWritable.remove(address);
                }
            } else if (isReadOnly(endpoint)) {
                Address address = readonlyToAddress.remove(endpoint);
                ReadOnlyEntry existing = addressToReadonly.get(address);
                if (existing != null && existing.endpoint().equals(endpoint)) {
                    addressToReadonly.remove(address);
                }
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

        /** 返回探测失败后需要恢复的隔离 UID。 */
        public Optional<Long> quarantinedUidToRestore(Address address) {
            EndpointPolicy policy = addressToWritable.get(address);
            if (policy instanceof Quarantined q) {
                return Optional.of(q.uid());
            }
            if (policy instanceof Pass(ActorRef ignored, Optional<Long> uid) && uid.isPresent()) {
                return Optional.empty();
            }
            if (addressToReadonly.containsKey(address)) {
                return Optional.empty();
            }
            RefuseEntry restore = probeRestoreQuarantinedUid.get(address);
            return restore == null ? Optional.empty() : Optional.of(restore.uid());
        }

        /** 将失败端点转换为临时门控墓碑（若已被隔离或已被替换则保持现状）。 */
        public void markAsFailed(ActorRef endpoint, Duration retryGateClosedFor) {
            long deadline = System.nanoTime() + retryGateClosedFor.toNanos();
            if (isWritable(endpoint)) {
                Address address = writableToAddress.remove(endpoint);
                EndpointPolicy current = addressToWritable.get(address);
                if (current instanceof Quarantined || current instanceof Gated) {
                    return;
                }
                if (current == null || (current instanceof Pass(ActorRef ep, Optional<Long> ignored) && ep.equals(endpoint))) {
                    addressToWritable.put(address, new Gated(deadline));
                }
            } else if (isReadOnly(endpoint)) {
                Address address = readonlyToAddress.remove(endpoint);
                ReadOnlyEntry existing = addressToReadonly.get(address);
                if (existing != null && existing.endpoint().equals(endpoint)) {
                    addressToReadonly.remove(address);
                }
            }
        }

        /** 仅在无其他已确认 incarnation 时记录待恢复隔离 UID。 */
        public void markUidAsQuarantined(Address address, long uid, Duration quarantineDuration) {
            long deadline = System.nanoTime() + quarantineDuration.toNanos();
            addressToRefuseUid.put(address, new RefuseEntry(uid, deadline));
            RefuseEntry stale = addressToStaleUid.get(address);
            if (stale != null && stale.uid() == uid) {
                addressToStaleUid.remove(address);
            }
            boolean hasConfirmedOtherIncarnation =
                    (addressToWritable.get(address) instanceof Pass(ActorRef ignored, Optional<Long> activeUid)
                            && activeUid.isPresent() && activeUid.get() != uid)
                    || (addressToReadonly.get(address) instanceof ReadOnlyEntry ro && ro.uid() != uid);
            if (!hasConfirmedOtherIncarnation) {
                probeRestoreQuarantinedUid.put(address, new RefuseEntry(uid, deadline));
            }
        }

        /** 将指定地址与 UID 标记为隔离并同步写入拒收表。 */
        public void markAsQuarantined(Address address, long uid, Duration quarantineDuration) {
            long deadline = System.nanoTime() + quarantineDuration.toNanos();
            clearOverwrittenWritable(address);
            addressToWritable.put(address, new Quarantined(uid, deadline));
            addressToRefuseUid.put(address, new RefuseEntry(uid, deadline));
            RefuseEntry stale = addressToStaleUid.get(address);
            if (stale != null && stale.uid() == uid) {
                addressToStaleUid.remove(address);
            }
            probeRestoreQuarantinedUid.put(address, new RefuseEntry(uid, deadline));
        }

        public void removePolicy(Address address) {
            clearOverwrittenWritable(address);
            addressToWritable.remove(address);
            probeRestoreQuarantinedUid.remove(address);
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
            probeRestoreQuarantinedUid.entrySet().removeIf(entry -> !entry.getValue().hasTimeLeft());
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
            keepQuarantinedOr(
                    endpoints.addressForWriter(getSender()).orElse(null),
                    () -> endpoints.markAsFailed(getSender(), settings.RetryGateClosedFor));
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
        Optional<Long> restoreUid = remoteAddress == null
                ? Optional.empty()
                : endpoints.quarantinedUidToRestore(remoteAddress);
        boolean restoreAllowed = restoreUid.isPresent()
                && (!(endpoints.writableEndpointWithPolicyFor(remoteAddress).orElse(null) instanceof Pass(ActorRef ep, Optional<Long> uid))
                        || (ep.equals(getSender()) && uid.isEmpty()));
        if (restoreAllowed) {
            log.info(
                    "Quarantined address [{}] is still unreachable or has not been restarted. Keeping it quarantined.",
                    remoteAddress);
            endpoints.markAsQuarantined(remoteAddress, restoreUid.get(), settings.QuarantineDuration);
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
                    dropResumableReadersForWriter(endpoint);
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
                    Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(remoteAddr);
                    if (policy.isPresent()
                            && policy.get() instanceof Pass(ActorRef ep, Optional<Long> oldUidOpt)
                            && ep.equals(getSender())) {
                        boolean explicitlyQuarantined = endpoints.isQuarantined(remoteAddr, g.uid());
                        boolean stale = endpoints.isStaleUid(remoteAddr, g.uid());
                        if (explicitlyQuarantined || stale) {
                            handleRefusedGotUid(ep, remoteAddr, g.uid(), explicitlyQuarantined);
                        } else {
                            handleAcceptedGotUid(ep, oldUidOpt, remoteAddr, g.uid());
                        }
                    }
                    handleStashedInbound(getSender(), false);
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

    private void handleRefusedGotUid(ActorRef endpoint, Address remoteAddress, long uid, boolean explicitlyQuarantined) {
        dropResumableReadersForWriter(endpoint);
        TapioProtocolHandle pending = pendingReadHandoffs.get(endpoint);
        if (pending != null && disassociateIfRefused(pending,
                "the pending association is from a superseded remote incarnation")) {
            pendingReadHandoffs.remove(endpoint);
        }
        stopQuarantinedInbound(remoteAddress, Optional.of(uid), explicitlyQuarantined,
                "the handle belonged to a superseded remote incarnation");
        if (explicitlyQuarantined) {
            endpoints.unregisterEndpoint(endpoint);
            Optional<EndpointRegistry.ReadOnlyEntry> ro = endpoints.readOnlyEndpointFor(remoteAddress);
            if (ro.isPresent() && ro.get().uid() != uid) {
                endpoints.markUidAsQuarantined(remoteAddress, uid, settings.QuarantineDuration);
            } else {
                endpoints.markAsQuarantined(remoteAddress, uid, settings.QuarantineDuration);
            }
            getContext().stop(endpoint);
        } else {
            log.warning(
                    "Outbound association to [{}] reached UID [{}], which belongs to a superseded incarnation of the "
                            + "remote system. Address is now gated for {} ms.",
                    remoteAddress, uid, settings.RetryGateClosedFor.toMillis());
            endpoints.markAsFailed(endpoint, settings.RetryGateClosedFor);
            getContext().stop(endpoint);
        }
    }

    private void handleAcceptedGotUid(ActorRef endpoint, Optional<Long> oldUidOpt, Address remoteAddress, long uid) {
        if (oldUidOpt.isPresent() && oldUidOpt.get() != uid) {
            endpoints.registerStaleUid(remoteAddress, oldUidOpt.get(), settings.QuarantineDuration);
        }
        TapioProtocolHandle pending = pendingReadHandoffs.remove(endpoint);
        if (pending != null) {
            pending.disassociate("the existing writable association reconnected with a fresh reader", log);
            if (pending.handshakeInfo().uid() != uid) {
                endpoints.registerStaleUid(remoteAddress, pending.handshakeInfo().uid(), settings.QuarantineDuration);
            }
        }
        Optional<EndpointRegistry.ReadOnlyEntry> ro = endpoints.readOnlyEndpointFor(remoteAddress);
        if (ro.isPresent() && ro.get().uid() != uid) {
            ActorRef roEndpoint = ro.get().endpoint();
            long staleRoUid = ro.get().uid();
            clearPendingReadHandoffsFor(remoteAddress, uid,
                    "the existing readOnly association was replaced by a newer incarnation");
            stopAndUnregisterReadOnlyEndpoint(roEndpoint);
            endpoints.registerStaleUid(remoteAddress, staleRoUid, settings.QuarantineDuration);
        }
        endpoints.registerWritableEndpointUid(remoteAddress, uid);
    }

    private void stopAndUnregisterReadOnlyEndpoint(ActorRef roEndpoint) {
        readOnlyReaderResumptions.remove(roEndpoint);
        readOnlyEndpointHandles.remove(roEndpoint);
        endpoints.unregisterEndpoint(roEndpoint);
        getContext().stop(roEndpoint);
    }

    private void dropResumableReadersForWriter(ActorRef writer) {
        readOnlyReaderResumptions.entrySet().removeIf(entry -> entry.getValue().writer().equals(writer));
    }

    private boolean disassociateIfRefused(TapioProtocolHandle handle, String nonQuarantineReason) {
        Address remoteAddr = canonicalAddress(handle.remoteAddress());
        long uid = handle.handshakeInfo().uid();
        if (endpoints.isQuarantined(remoteAddr, uid)) {
            handle.disassociate(AssociationHandle.Quarantined.INSTANCE, log);
            return true;
        }
        if (endpoints.isStaleUid(remoteAddr, uid)) {
            handle.disassociate(nonQuarantineReason, log);
            return true;
        }
        return false;
    }

    private void clearPendingReadHandoffsFor(Address remoteAddress, long incomingUid, String reason) {
        Iterator<Map.Entry<ActorRef, TapioProtocolHandle>> it = pendingReadHandoffs.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<ActorRef, TapioProtocolHandle> entry = it.next();
            TapioProtocolHandle h = entry.getValue();
            if (canonicalAddress(h.remoteAddress()).equals(remoteAddress)) {
                if (endpoints.isQuarantined(remoteAddress, h.handshakeInfo().uid())) {
                    h.disassociate(AssociationHandle.Quarantined.INSTANCE, log);
                } else {
                    h.disassociate(reason, log);
                }
                if (h.handshakeInfo().uid() != incomingUid) {
                    endpoints.registerStaleUid(remoteAddress, h.handshakeInfo().uid(), settings.QuarantineDuration);
                }
                it.remove();
            }
        }
    }

    private void stopQuarantinedInbound(
            Address address, Optional<Long> uidToQuarantineOption, boolean sendQuarantinedPdu,
            String nonQuarantineReason) {
        Optional<EndpointRegistry.ReadOnlyEntry> ro = endpoints.readOnlyEndpointFor(address);
        if (ro.isPresent()) {
            if (uidToQuarantineOption.isEmpty() || uidToQuarantineOption.get() == ro.get().uid()) {
                stopAndUnregisterReadOnlyEndpoint(ro.get().endpoint());
            }
        }

        Iterator<Map.Entry<ActorRef, TapioProtocolHandle>> pendingIt = pendingReadHandoffs.entrySet().iterator();
        while (pendingIt.hasNext()) {
            Map.Entry<ActorRef, TapioProtocolHandle> entry = pendingIt.next();
            if (matchesQuarantine(entry.getValue(), address, uidToQuarantineOption)) {
                if (sendQuarantinedPdu) {
                    entry.getValue().disassociate(AssociationHandle.Quarantined.INSTANCE, log);
                } else {
                    entry.getValue().disassociate(nonQuarantineReason, log);
                }
                readOnlyReaderResumptions.remove(entry.getKey());
                readOnlyEndpointHandles.remove(entry.getKey());
                dropResumableReadersForWriter(entry.getKey());
                endpoints.unregisterEndpoint(entry.getKey());
                getContext().stop(entry.getKey());
                pendingIt.remove();
            }
        }

        for (Map.Entry<ActorRef, List<Transport.InboundAssociation>> entry : stashedInbound.entrySet()) {
            entry.getValue().removeIf(assoc -> {
                TapioProtocolHandle h = (TapioProtocolHandle) assoc.association();
                boolean drop = matchesQuarantine(h, address, uidToQuarantineOption);
                if (drop) {
                    if (sendQuarantinedPdu) {
                        h.disassociate(AssociationHandle.Quarantined.INSTANCE, log);
                    } else {
                        h.disassociate(nonQuarantineReason, log);
                    }
                }
                return drop;
            });
        }
    }

    private void handleQuarantine(Address address, Optional<Long> uidToQuarantineOption) {
        Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(address);
        if (uidToQuarantineOption.isEmpty()) {
            if (policy.isPresent() && policy.get() instanceof Pass(ActorRef endpoint, Optional<Long> ignored)) {
                dropResumableReadersForWriter(endpoint);
                getContext().stop(endpoint);
                log.warning(
                        "Association to [{}] with unknown UID is reported as quarantined, but address cannot be "
                                + "quarantined without knowing the UID, gating instead for {} ms.",
                        address, settings.RetryGateClosedFor.toMillis());
                endpoints.markAsFailed(endpoint, settings.RetryGateClosedFor);
            }
        } else {
            long qUid = uidToQuarantineOption.get();
            boolean alreadyQuarantined = endpoints.isQuarantined(address, qUid);
            boolean hasOtherReadOnly = endpoints.readOnlyEndpointFor(address)
                    .map(r -> r.uid() != qUid).orElse(false);
            if (policy.isPresent() && policy.get() instanceof Pass(ActorRef endpoint, Optional<Long> uidOption)) {
                if (uidOption.isPresent() && uidOption.get() == qUid) {
                    dropResumableReadersForWriter(endpoint);
                    endpoints.unregisterEndpoint(endpoint);
                    getContext().stop(endpoint);
                    if (hasOtherReadOnly) {
                        endpoints.markUidAsQuarantined(address, qUid, settings.QuarantineDuration);
                    } else {
                        endpoints.markAsQuarantined(address, qUid, settings.QuarantineDuration);
                    }
                } else {
                    endpoints.markUidAsQuarantined(address, qUid, settings.QuarantineDuration);
                }
            } else if (hasOtherReadOnly) {
                endpoints.markUidAsQuarantined(address, qUid, settings.QuarantineDuration);
            } else {
                endpoints.markAsQuarantined(address, qUid, settings.QuarantineDuration);
            }
            if (!alreadyQuarantined) {
                eventPublisher.notifyListeners(new QuarantinedEvent(address, qUid));
            }
        }
        stopQuarantinedInbound(address, uidToQuarantineOption, uidToQuarantineOption.isPresent(),
                "the handle was gated due to quarantine with unknown UID");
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

    private void acceptInboundWithoutReadOnly(
            Transport.InboundAssociation ia, TapioProtocolHandle handle, boolean writerIsIdle) {
        Address remoteAddr = canonicalAddress(handle.remoteAddress());
        long inboundUid = handle.handshakeInfo().uid();
        Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(remoteAddr);
        if (policy.isPresent() && policy.get() instanceof Pass(ActorRef ep, Optional<Long> uidOpt)) {
            if (uidOpt.isEmpty()) {
                clearPendingReadHandoffsFor(remoteAddr, inboundUid,
                        "the existing readOnly association was replaced by a new incoming one");
                if (!writerIsIdle) {
                    ep.tell(ReliableDeliverySupervisor.IsIdle.INSTANCE, getSelf());
                    stashedInbound.computeIfAbsent(ep, ignored -> new ArrayList<>()).add(ia);
                } else {
                    createAndRegisterEndpoint(handle);
                }
            } else if (inboundUid == uidOpt.get()) {
                TapioProtocolHandle previousPending = pendingReadHandoffs.get(ep);
                if (previousPending != null && previousPending.handshakeInfo().uid() == inboundUid
                        && previousPending.inboundMessageDispatched().get()) {
                    handle.inboundMessageDispatched().set(true);
                }
                clearPendingReadHandoffsFor(remoteAddr, inboundUid,
                        "the existing writable association was replaced by a new incoming one");
                pendingReadHandoffs.put(ep, handle);
                ep.tell(new EndpointWriter.StopReading(ep, getSelf()), getSelf());
                ep.tell(ReliableDeliverySupervisor.Ungate.INSTANCE, getSelf());
            } else {
                dropResumableReadersForWriter(ep);
                getContext().stop(ep);
                endpoints.unregisterEndpoint(ep);
                TapioProtocolHandle droppedPending = pendingReadHandoffs.remove(ep);
                if (droppedPending != null) {
                    droppedPending.disassociate("the existing writable association was replaced by a new incoming one", log);
                }
                endpoints.registerStaleUid(remoteAddr, uidOpt.get(), settings.QuarantineDuration);
                clearPendingReadHandoffsFor(remoteAddr, inboundUid,
                        "the existing readOnly association was replaced by a new incoming one");
                createAndRegisterEndpoint(handle);
            }
        } else {
            clearPendingReadHandoffsFor(remoteAddr, inboundUid,
                    "the existing readOnly association was replaced by a new incoming one");
            createAndRegisterEndpoint(handle);
        }
    }

    private void handleInboundAssociation(Transport.InboundAssociation ia, boolean writerIsIdle) {
        if (!(ia.association() instanceof TapioProtocolHandle handle)) {
            return;
        }
        Address remoteAddr = canonicalAddress(handle.remoteAddress());
        long inboundUid = handle.handshakeInfo().uid();
        if (disassociateIfRefused(handle, "the incoming association is from a superseded remote incarnation")) {
            return;
        }
        Optional<EndpointRegistry.ReadOnlyEntry> ro = endpoints.readOnlyEndpointFor(remoteAddr);
        if (ro.isPresent()) {
            ActorRef endpoint = ro.get().endpoint();
            long existingRoUid = ro.get().uid();
            if (existingRoUid == inboundUid) {
                clearPendingReadHandoffsFor(remoteAddr, inboundUid,
                        "the existing readOnly association was replaced by a new incoming one");
                TapioProtocolHandle previousHandle = readOnlyEndpointHandles.get(endpoint);
                if (previousHandle != null) {
                    handle.setInboundMessageDispatched(previousHandle.inboundMessageDispatched());
                }
                readOnlyEndpointHandles.put(endpoint, handle);
                pendingReadHandoffs.put(endpoint, handle);
                endpoint.tell(new EndpointWriter.TakeOver(handle, getSelf()), getSelf());
                Optional<EndpointPolicy> policy = endpoints.writableEndpointWithPolicyFor(remoteAddr);
                if (policy.isPresent() && policy.get() instanceof Pass(ActorRef ep, Optional<Long> uidOpt)) {
                    if (uidOpt.isEmpty() || uidOpt.get() == inboundUid) {
                        ep.tell(ReliableDeliverySupervisor.Ungate.INSTANCE, getSelf());
                    } else {
                        dropResumableReadersForWriter(ep);
                        getContext().stop(ep);
                        endpoints.unregisterEndpoint(ep);
                        TapioProtocolHandle droppedPending = pendingReadHandoffs.remove(ep);
                        if (droppedPending != null) {
                            droppedPending.disassociate("the existing writable association was replaced by a new incoming one", log);
                        }
                        endpoints.registerStaleUid(remoteAddr, uidOpt.get(), settings.QuarantineDuration);
                    }
                }
            } else {
                clearPendingReadHandoffsFor(remoteAddr, inboundUid,
                        "the existing readOnly association was replaced by a new incoming one");
                stopAndUnregisterReadOnlyEndpoint(endpoint);
                endpoints.registerStaleUid(remoteAddr, existingRoUid, settings.QuarantineDuration);
                acceptInboundWithoutReadOnly(ia, handle, writerIsIdle);
            }
            return;
        }
        acceptInboundWithoutReadOnly(ia, handle, writerIsIdle);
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
            readOnlyEndpointHandles.put(endpoint, handle);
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
        if (disassociateIfRefused(handle, "the pending association is from a superseded remote incarnation")) {
            return false;
        }
        Address localAddr = canonicalAddress(handle.localAddress());
        Address remoteAddr = canonicalAddress(handle.remoteAddress());
        if (!endpoints.hasWritableEndpointFor(remoteAddr)) {
            Optional<EndpointRegistry.ReadOnlyEntry> existingRo = endpoints.readOnlyEndpointFor(remoteAddr);
            existingRo.ifPresent(ro -> stopAndUnregisterReadOnlyEndpoint(ro.endpoint()));
            readOnlyReaderResumptions.remove(takingOverFrom);
            readOnlyEndpointHandles.remove(takingOverFrom);
            createAndRegisterEndpoint(handle);
            return true;
        }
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
        Optional<EndpointRegistry.ReadOnlyEntry> existingRo = endpoints.readOnlyEndpointFor(remoteAddr);
        if (existingRo.isPresent() && !existingRo.get().endpoint().equals(endpoint)) {
            stopAndUnregisterReadOnlyEndpoint(existingRo.get().endpoint());
        }
        endpoints.registerReadOnlyEndpoint(remoteAddr, endpoint, handle.handshakeInfo().uid());
        readOnlyReaderResumptions.remove(takingOverFrom);
        readOnlyEndpointHandles.remove(takingOverFrom);
        readOnlyEndpointHandles.put(endpoint, handle);
        if (resumableReader != null) {
            readOnlyReaderResumptions.put(endpoint, resumableReader);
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
        boolean wasDispatched = roHandle == null || roHandle.inboundMessageDispatched().get();
        Optional<EndpointPolicy> currentPolicy = endpoints.writableEndpointWithPolicyFor(resumable.remoteAddress());
        if (currentPolicy.isPresent()
                && currentPolicy.get() instanceof Pass(ActorRef w, Optional<Long> u)
                && w.equals(resumable.writer())
                && u.isPresent()
                && u.get() == resumable.uid()) {
            TapioProtocolHandle pending = pendingReadHandoffs.get(w);
            if (pending != null && canonicalAddress(pending.remoteAddress()).equals(resumable.remoteAddress())
                    && pending.handshakeInfo().uid() == resumable.uid()) {
                if (wasDispatched) {
                    pending.inboundMessageDispatched().set(true);
                }
                return;
            }
            Optional<EndpointRegistry.ReadOnlyEntry> activeRo = endpoints.readOnlyEndpointFor(resumable.remoteAddress());
            if (activeRo.isPresent() && activeRo.get().uid() == resumable.uid()
                    && !activeRo.get().endpoint().equals(readOnlyEndpoint)) {
                readOnlyReaderResumptions.put(activeRo.get().endpoint(), resumable);
                if (wasDispatched) {
                    TapioProtocolHandle activeHandle = readOnlyEndpointHandles.get(activeRo.get().endpoint());
                    if (activeHandle != null) {
                        activeHandle.inboundMessageDispatched().set(true);
                    }
                }
                return;
            }
            if (wasDispatched) {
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
            if (disassociateIfRefused(withHandle, "the pending association is from a superseded remote incarnation")) {
                readOnlyReaderResumptions.remove(takingOverFrom);
                readOnlyEndpointHandles.remove(takingOverFrom);
                endpoints.unregisterEndpoint(takingOverFrom);
                getContext().stop(takingOverFrom);
                return;
            }
            Address remoteAddr = canonicalAddress(withHandle.remoteAddress());
            Optional<EndpointRegistry.ReadOnlyEntry> currentRo = endpoints.readOnlyEndpointFor(remoteAddr);
            if (currentRo.isEmpty() || !currentRo.get().endpoint().equals(takingOverFrom)) {
                withHandle.disassociate("the readOnly endpoint was already replaced or removed", log);
                return;
            }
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
