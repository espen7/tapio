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

import com.google.protobuf.ByteString;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorIdentity;
import io.github.espen7.tapio.actor.ActorSelectionMessage;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.Dropped;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Identify;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.OneForOneStrategy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Status;
import io.github.espen7.tapio.actor.SupervisorStrategy;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.actor.WrappedMessage;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.MessageDispatcher;
import io.github.espen7.tapio.event.LogEvent;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.remote.transport.AssociationHandle;
import io.github.espen7.tapio.remote.transport.TapioPduCodec;
import io.github.espen7.tapio.remote.transport.TapioProtocolHandle;
import io.github.espen7.tapio.remote.transport.TapioProtocolTransport;
import io.github.espen7.tapio.remote.transport.Transport;
import io.github.espen7.tapio.serialization.Serialization;
import io.github.espen7.tapio.util.NonFatal;

import java.io.NotSerializableException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * INTERNAL API：负责单个连接句柄出站消息序列化、优先级/写背压缓冲、自适应退避与捎带 ACK 的端点 Actor。
 */
@InternalApi
public final class EndpointWriter extends EndpointActor {

    /** 通知当前只读关联被新入站关联接管的控制消息。 */
    public record TakeOver(TapioProtocolHandle handle, ActorRef replyTo) implements NoSerializationVerificationNeeded {
    }

    /** 接管前状态交接完成回复。 */
    public record TookOver(ActorRef writer, TapioProtocolHandle handle) implements NoSerializationVerificationNeeded {
    }

    /** 写背压退避恢复发送定时消息。 */
    public static final class BackoffTimer {
        public static final BackoffTimer INSTANCE = new BackoffTimer();

        private BackoffTimer() {
        }
    }

    /** 请求刷新待发送与确认数据后停止的指令。 */
    public static final class FlushAndStop {
        public static final FlushAndStop INSTANCE = new FlushAndStop();

        private FlushAndStop() {
        }
    }

    /** 刷新等待超时哨兵消息。 */
    private static final class FlushAndStopTimeout {
        private static final FlushAndStopTimeout INSTANCE = new FlushAndStopTimeout();

        private FlushAndStopTimeout() {
        }
    }

    /** 检查是否到达纯 ACK 空闲超时定时消息。 */
    public static final class AckIdleCheckTimer {
        public static final AckIdleCheckTimer INSTANCE = new AckIdleCheckTimer();

        private AckIdleCheckTimer() {
        }
    }

    /** 通知停止通过当前句柄继续读取业务消息（用于被动连接切换）。 */
    public record StopReading(ActorRef writer, ActorRef replyTo) {
    }

    /** 恢复从当前句柄读取并派发消息。 */
    public static final class ResumeReading {
        public static final ResumeReading INSTANCE = new ResumeReading();

        private ResumeReading() {
        }
    }

    /** 确认已暂停读取并在缓冲区清空前不丢失消息的响应。 */
    public record StoppedReading(ActorRef writer) {
    }

    /** 异步出站握手完成得到的 {@link TapioProtocolHandle} 包装消息。 */
    public record Handle(TapioProtocolHandle handle) implements NoSerializationVerificationNeeded {
    }

    /** 来自 {@link EndpointReader} 的待捎带或单独发送确认。 */
    public record OutboundAck(Ack ack) {
    }

    private static final int SEND_BUFFER_BATCH_SIZE = 5;
    private static final long MIN_ADAPTIVE_BACKOFF_NANOS = 300_000L;
    private static final long MAX_ADAPTIVE_BACKOFF_NANOS = 2_000_000L;
    private static final long LOG_BUFFER_SIZE_INTERVAL_NANOS = 5_000_000_000L;
    private static final int MAX_WRITE_COUNT = 50;
    static final Duration DEFAULT_HANDOFF_TIMEOUT = Duration.ofSeconds(2);

    /**
     * 创建 {@link EndpointWriter} 的 {@link Props}。
     */
    public static Props props(
            Optional<TapioProtocolHandle> handleOrActive,
            Address localAddress,
            Address remoteAddress,
            Optional<Long> refuseUid,
            TapioProtocolTransport transport,
            RemoteSettings settings,
            ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers,
            Optional<ActorRef> reliableDeliverySupervisor) {
        return Props.create(EndpointWriter.class, () -> new EndpointWriter(
                handleOrActive,
                localAddress,
                remoteAddress,
                refuseUid,
                transport,
                settings,
                receiveBuffers,
                reliableDeliverySupervisor));
    }

    private final Optional<Long> refuseUid;
    private final TapioProtocolTransport protoTransport;
    private final ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers;
    private final Optional<ActorRef> reliableDeliverySupervisor;
    private final ExtendedActorSystem extendedSystem;
    private final MessageDispatcher backoffDispatcher;
    private final RemoteActorRefProvider provider;
    private final InboundMessageDispatcher msgDispatch;
    private final boolean inbound;
    private final Deque<Object> buffer = new ArrayDeque<>();
    private final Deque<EndpointManager.Send> prioBuffer = new ArrayDeque<>();
    private final AtomicInteger readerId = new AtomicInteger(0);
    private final Cancellable ackIdleTimer;

    private ActorRef reader;
    private Optional<TapioProtocolHandle> handle;
    private long ackDeadlineNanos;
    private Ack lastAck;
    private AssociationHandle.DisassociateInfo stopReason = AssociationHandle.Unknown.INSTANCE;
    private long largeBufferLogTimestamp = System.nanoTime();
    private int writeCount = 0;
    private int maxWriteCount = MAX_WRITE_COUNT;
    private long adaptiveBackoffNanos = 1_000_000L;
    private boolean fullBackoff = false;

    private EndpointWriter(
            Optional<TapioProtocolHandle> handleOrActive,
            Address localAddress,
            Address remoteAddress,
            Optional<Long> refuseUid,
            TapioProtocolTransport transport,
            RemoteSettings settings,
            ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers,
            Optional<ActorRef> reliableDeliverySupervisor) {
        super(localAddress, remoteAddress, transport, settings);
        this.refuseUid = refuseUid;
        this.protoTransport = transport;
        this.receiveBuffers = receiveBuffers;
        this.reliableDeliverySupervisor = reliableDeliverySupervisor;
        this.handle = handleOrActive;
        this.inbound = handleOrActive.isPresent();
        this.extendedSystem = (ExtendedActorSystem) getContext().system();
        this.backoffDispatcher = getContext().system().dispatchers()
                .lookup("tapio.remote.classic.backoff-remote-dispatcher");
        this.provider = RARP.INSTANCE.get(extendedSystem).provider();
        this.msgDispatch = new DefaultMessageDispatcher(extendedSystem, provider, log());
        this.ackDeadlineNanos = newAckDeadlineNanos();
        java.time.Duration ackInterval = settings.SysMsgAckTimeout.dividedBy(2);
        this.ackIdleTimer = getContext().system().scheduler().scheduleWithFixedDelay(
                ackInterval,
                ackInterval,
                getSelf(),
                AckIdleCheckTimer.INSTANCE,
                getContext().dispatcher(),
                getSelf());
    }

    private long newAckDeadlineNanos() {
        return System.nanoTime() + settings.SysMsgAckTimeout.toNanos();
    }

    private boolean isAckDeadlineOverdue() {
        return System.nanoTime() - ackDeadlineNanos >= 0L;
    }

    @Override
    public boolean inbound() {
        return inbound;
    }

    @Override
    public SupervisorStrategy supervisorStrategy() {
        return new OneForOneStrategy(false, cause -> {
            if (cause instanceof ShutDownAssociation) {
                return publishAndStopOrThrow(cause, LogEvent.Level.INFO);
            }
            if (NonFatal.apply(cause)) {
                return publishAndStopOrThrow(cause, LogEvent.Level.ERROR);
            }
            return SupervisorStrategy.Directive.Escalate;
        });
    }

    private SupervisorStrategy.Directive publishAndStopOrThrow(Throwable cause, LogEvent.Level level) {
        if (cause instanceof EndpointDisassociatedException) {
            publishDisassociated();
        } else {
            publishError(cause, level);
        }
        return SupervisorStrategy.Directive.Escalate;
    }

    private void failAndThrow(RuntimeException cause, LogEvent.Level level) {
        if (cause instanceof EndpointDisassociatedException) {
            publishDisassociated();
        } else {
            publishError(cause, level);
        }
        throw cause;
    }

    @Override
    public void preStart() {
        if (handle.isPresent()) {
            this.reader = startReadEndpoint(handle.get());
        } else {
            Patterns.pipe(
                            protoTransport.associate(remoteAddress, refuseUid).thenApply(h -> (Object) new Handle(h)),
                            getContext().dispatcher())
                    .to(getSelf());
        }
    }

    @Override
    public void postRestart(Throwable reason) {
        throw new IllegalStateException("EndpointWriter must not be restarted");
    }

    private TakeOver pendingTakeOver;
    private Cancellable handoffTimer;
    private ActorRef handoffStateActor;
    private boolean handoffBarrierPending;

    private record HandoffTimeout(ActorRef expectedReader)
            implements NoSerializationVerificationNeeded, DeadLetterSuppression {
    }

    private record HandoffForceTimeout(ActorRef expectedReader)
            implements NoSerializationVerificationNeeded, DeadLetterSuppression {
    }

    private record HandoffStateActorBarrier(ActorRef expectedReader)
            implements NoSerializationVerificationNeeded {
    }

    private void cancelHandoffTimer() {
        if (handoffTimer != null) {
            handoffTimer.cancel();
            handoffTimer = null;
        }
    }

    private void resetHandoffState() {
        cancelHandoffTimer();
        handoffStateActor = null;
        handoffBarrierPending = false;
    }

    private void nudgeOldReaderOnHandoffTimeout(ActorRef expectedReader, long elapsedMillis) {
        log().warning("Timed out after [{}] ms waiting for old reader [{}] to stop during TakeOver handoff",
                elapsedMillis, expectedReader);
        expectedReader.tell(new AssociationHandle.Disassociated(AssociationHandle.Unknown.INSTANCE), getSelf());
    }

    @Override
    public void postStop() {
        ackIdleTimer.cancel();
        resetHandoffState();
        pendingTakeOver = null;
        EndpointManager.Send ps;
        while ((ps = prioBuffer.poll()) != null) {
            extendedSystem.deadLetters().tell(ps, ActorRef.noSender);
        }
        Object item;
        while ((item = buffer.poll()) != null) {
            extendedSystem.deadLetters().tell(item, ActorRef.noSender);
        }
        handle.ifPresent(h -> h.disassociate(stopReason, log()));
        eventPublisher.notifyListeners(new DisassociatedEvent(localAddress, remoteAddress, inbound));
    }

    @Override
    public Receive createReceive() {
        return handle.isEmpty() ? initializing() : writing();
    }

    private Receive initializing() {
        return receiveBuilder()
                .match(EndpointManager.Send.class, this::enqueueInBuffer)
                .match(Status.Failure.class,
                        f -> f.cause() instanceof Transport.InvalidAssociationException,
                        f -> failAndThrow(
                                new InvalidAssociation(localAddress, remoteAddress, f.cause()),
                                LogEvent.Level.WARNING))
                .match(Status.Failure.class,
                        f -> failAndThrow(
                                new EndpointAssociationException(
                                        "Association failed with [" + remoteAddress + "]", f.cause()),
                                LogEvent.Level.DEBUG))
                .match(Handle.class, h -> {
                    TapioProtocolHandle inboundHandle = h.handle();
                    getContext().parent().tell(
                            new ReliableDeliverySupervisor.GotUid(
                                    inboundHandle.handshakeInfo().uid(), remoteAddress),
                            getSelf());
                    this.handle = Optional.of(inboundHandle);
                    this.reader = startReadEndpoint(inboundHandle);
                    eventPublisher.notifyListeners(new AssociatedEvent(localAddress, remoteAddress, inbound));
                    becomeWritingOrSendBufferedMessages();
                })
                .matchAny(this::handleCommon)
                .build();
    }

    private Receive writing() {
        return receiveBuilder()
                .match(EndpointManager.Send.class, s -> {
                    if (!writeSend(s)) {
                        enqueueInBuffer(s);
                        scheduleBackoffTimer();
                        getContext().become(buffering());
                    }
                })
                .match(FlushAndStop.class, ignored -> flushAndStop())
                .match(AckIdleCheckTimer.class, ignored -> isAckDeadlineOverdue(), ignored -> trySendPureAck())
                .matchAny(this::handleCommon)
                .build();
    }

    private boolean hasBufferedReadControl() {
        if (buffer.isEmpty()) {
            return false;
        }
        for (Object item : buffer) {
            if (item instanceof StopReading || item instanceof ResumeReading) {
                return true;
            }
        }
        return false;
    }

    private void forwardOrBufferStopReading(StopReading sr) {
        if (reader != null && !hasBufferedReadControl()) {
            reader.tell(sr, sr.replyTo());
        } else {
            enqueueInBuffer(sr);
        }
    }

    private void forwardOrBufferResumeReading() {
        if (reader != null && !hasBufferedReadControl()) {
            reader.tell(ResumeReading.INSTANCE, getSelf());
        } else {
            enqueueInBuffer(ResumeReading.INSTANCE);
        }
    }

    private Receive buffering() {
        return receiveBuilder()
                .match(EndpointManager.Send.class, this::enqueueInBuffer)
                .match(BackoffTimer.class, ignored -> sendBufferedMessages())
                .match(StopReading.class, this::forwardOrBufferStopReading)
                .match(ResumeReading.class, ignored -> forwardOrBufferResumeReading())
                .match(FlushAndStop.class, ignored -> {
                    buffer.offer(FlushAndStop.INSTANCE);
                    getContext().system().scheduler().scheduleOnce(
                            settings.FlushWait,
                            getSelf(),
                            FlushAndStopTimeout.INSTANCE,
                            getContext().dispatcher(),
                            getSelf());
                })
                .match(FlushAndStopTimeout.class, ignored -> flushAndStop())
                .matchAny(this::handleCommon)
                .build();
    }

    private Receive handoff() {
        return receiveBuilder()
                .match(Terminated.class, t -> t.actor().equals(reader), ignored -> {
                    resetHandoffState();
                    this.reader = null;
                    TakeOver pending = this.pendingTakeOver;
                    this.pendingTakeOver = null;
                    if (pending != null) {
                        this.handle = Optional.of(pending.handle());
                        this.reader = startReadEndpoint(pending.handle());
                        pending.replyTo().tell(new TookOver(getSelf(), pending.handle()), getSelf());
                        becomeWritingOrSendBufferedMessages();
                    } else {
                        flushAndStop();
                    }
                })
                .match(HandoffTimeout.class, ht -> ht.expectedReader().equals(reader), ht -> {
                    cancelHandoffTimer();
                    ActorRef stateActor = this.handoffStateActor;
                    if (stateActor != null) {
                        this.handoffStateActor = null;
                        this.handoffBarrierPending = true;
                        stateActor.tell(new Identify(new HandoffStateActorBarrier(ht.expectedReader())), getSelf());
                        this.handoffTimer = getContext().system().scheduler().scheduleOnce(
                                DEFAULT_HANDOFF_TIMEOUT, getSelf(), new HandoffForceTimeout(ht.expectedReader()),
                                getContext().dispatcher(), getSelf());
                    } else {
                        nudgeOldReaderOnHandoffTimeout(ht.expectedReader(), DEFAULT_HANDOFF_TIMEOUT.toMillis());
                    }
                })
                .match(ActorIdentity.class,
                        id -> handoffBarrierPending
                                && id.correlationId() instanceof HandoffStateActorBarrier b
                                && b.expectedReader().equals(reader),
                        id -> {
                            handoffBarrierPending = false;
                            cancelHandoffTimer();
                            nudgeOldReaderOnHandoffTimeout(reader, DEFAULT_HANDOFF_TIMEOUT.toMillis());
                        })
                .match(HandoffForceTimeout.class,
                        ft -> handoffBarrierPending && ft.expectedReader().equals(reader),
                        ft -> {
                            handoffBarrierPending = false;
                            cancelHandoffTimer();
                            nudgeOldReaderOnHandoffTimeout(ft.expectedReader(),
                                    DEFAULT_HANDOFF_TIMEOUT.multipliedBy(2).toMillis());
                        })
                .match(TakeOver.class, takeOver -> {
                    if (pendingTakeOver != null && pendingTakeOver.handle() != takeOver.handle()) {
                        pendingTakeOver.handle().disassociate("the association was replaced by a new one", log());
                    }
                    this.pendingTakeOver = takeOver;
                })
                .match(FlushAndStop.class, ignored -> {
                    resetHandoffState();
                    if (pendingTakeOver != null) {
                        pendingTakeOver.handle().disassociate(AssociationHandle.Shutdown.INSTANCE, log());
                        pendingTakeOver = null;
                    }
                    flushAndStop();
                })
                .match(EndpointManager.Send.class, this::enqueueInBuffer)
                .match(StopReading.class, this::enqueueInBuffer)
                .match(ResumeReading.class, ignored -> enqueueInBuffer(ResumeReading.INSTANCE))
                .match(OutboundAck.class, ignored -> { })
                .matchAny(this::handleCommon)
                .build();
    }

    private void handleCommon(Object message) {
        switch (message) {
            case Terminated t when t.actor().equals(reader) ->
                    failAndThrow(new EndpointDisassociatedException("Disassociated"), LogEvent.Level.DEBUG);
            case StopReading sr -> forwardOrBufferStopReading(sr);
            case ResumeReading ignored -> forwardOrBufferResumeReading();
            case TakeOver takeOver -> {
                if (reader != null) {
                    ActorRef oldReader = reader;
                    Optional<TapioProtocolHandle> prevHandle = this.handle;
                    this.handle = Optional.empty();
                    this.handoffStateActor = prevHandle.map(TapioProtocolHandle::stateActor).orElse(null);
                    prevHandle.ifPresent(h -> h.disassociate("the association was replaced by a new one", log()));
                    this.pendingTakeOver = takeOver;
                    this.handoffTimer = getContext().system().scheduler().scheduleOnce(
                            DEFAULT_HANDOFF_TIMEOUT, getSelf(), new HandoffTimeout(oldReader),
                            getContext().dispatcher(), getSelf());
                    getContext().become(handoff());
                } else {
                    takeOver.handle().disassociate(
                            "unexpected TakeOver while EndpointWriter has no active reader", log());
                    unhandled(message);
                }
            }
            case FlushAndStop ignored -> {
                this.stopReason = AssociationHandle.Shutdown.INSTANCE;
                getContext().stop(getSelf());
            }
            case OutboundAck ack -> {
                this.lastAck = ack.ack();
                if (isAckDeadlineOverdue()) {
                    trySendPureAck();
                }
            }
            case AckIdleCheckTimer ignored -> { }
            case FlushAndStopTimeout ignored -> { }
            case HandoffTimeout ignored -> { }
            case HandoffForceTimeout ignored -> { }
            case ActorIdentity id when id.correlationId() instanceof HandoffStateActorBarrier -> { }
            case BackoffTimer ignored -> { }
            default -> unhandled(message);
        }
    }

    private void enqueueInBuffer(Object msg) {
        if (msg instanceof EndpointManager.Send send
                && (send.message() instanceof PriorityMessage
                || (send.message() instanceof ActorSelectionMessage sel
                && sel.message() instanceof PriorityMessage))) {
            prioBuffer.offer(send);
        } else {
            buffer.offer(msg);
        }
    }

    private void becomeWritingOrSendBufferedMessages() {
        if (buffer.isEmpty() && prioBuffer.isEmpty()) {
            getContext().become(writing());
        } else {
            getContext().become(buffering());
            sendBufferedMessages();
        }
    }

    private void adjustAdaptiveBackoff() {
        maxWriteCount = Math.max(writeCount, maxWriteCount);
        if (writeCount <= SEND_BUFFER_BATCH_SIZE) {
            fullBackoff = true;
            adaptiveBackoffNanos = Math.min((long) (adaptiveBackoffNanos * 1.2), MAX_ADAPTIVE_BACKOFF_NANOS);
        } else if (writeCount >= maxWriteCount * 0.6) {
            adaptiveBackoffNanos = Math.max((long) (adaptiveBackoffNanos * 0.9), MIN_ADAPTIVE_BACKOFF_NANOS);
        } else if (writeCount <= maxWriteCount * 0.2) {
            adaptiveBackoffNanos = Math.min((long) (adaptiveBackoffNanos * 1.1), MAX_ADAPTIVE_BACKOFF_NANOS);
        }
        writeCount = 0;
    }

    private void sendBufferedMessages() {
        int size = buffer.size();
        boolean prioOk = writePrioLoop();
        boolean normalOk = prioOk && writeLoop(SEND_BUFFER_BATCH_SIZE);
        if (buffer.isEmpty() && prioBuffer.isEmpty()) {
            writeCount = 0;
            maxWriteCount = MAX_WRITE_COUNT;
            getContext().become(writing());
        } else if (normalOk) {
            getSelf().tell(BackoffTimer.INSTANCE, getSelf());
        } else {
            if (size > settings.LogBufferSizeExceeding) {
                long now = System.nanoTime();
                if (now - largeBufferLogTimestamp >= LOG_BUFFER_SIZE_INTERVAL_NANOS) {
                    log().warning(
                            "[{}] buffered messages in EndpointWriter for [{}]. "
                                    + "You should probably implement flow control to avoid flooding the remote connection.",
                            size, remoteAddress);
                    largeBufferLogTimestamp = now;
                }
            }
            adjustAdaptiveBackoff();
            scheduleBackoffTimer();
        }
    }

    private boolean writePrioLoop() {
        while (!prioBuffer.isEmpty()) {
            EndpointManager.Send head = prioBuffer.peek();
            if (!writeSend(head)) {
                return false;
            }
            prioBuffer.poll();
        }
        return true;
    }

    private boolean writeLoop(int count) {
        int remaining = count;
        while (remaining > 0 && !buffer.isEmpty()) {
            Object head = buffer.peek();
            boolean ok = switch (head) {
                case EndpointManager.Send s -> writeSend(s);
                case FlushAndStop ignored -> {
                    flushAndStop();
                    yield false;
                }
                case StopReading sr -> {
                    if (reader != null) {
                        reader.tell(sr, sr.replyTo());
                    }
                    yield true;
                }
                case ResumeReading ignored -> {
                    if (reader != null) {
                        reader.tell(ResumeReading.INSTANCE, getSelf());
                    }
                    yield true;
                }
                default -> throw new IllegalArgumentException("Unexpected message type: " + head.getClass());
            };
            if (!ok) {
                return false;
            }
            buffer.poll();
            writeCount += 1;
            remaining -= 1;
        }
        return true;
    }

    private void scheduleBackoffTimer() {
        if (fullBackoff) {
            fullBackoff = false;
            getContext().system().scheduler().scheduleOnce(
                    settings.BackoffPeriod, getSelf(), BackoffTimer.INSTANCE,
                    getContext().dispatcher(), getSelf());
        } else {
            ActorRef selfRef = getSelf();
            long deadline = System.nanoTime() + adaptiveBackoffNanos;
            CompletableFuture.runAsync(() -> {
                long remaining = deadline - System.nanoTime();
                while (remaining > 0L) {
                    LockSupport.parkNanos(remaining);
                    remaining = deadline - System.nanoTime();
                }
                selfRef.tell(BackoffTimer.INSTANCE, ActorRef.noSender);
            }, backoffDispatcher);
        }
    }

    private boolean writeSend(EndpointManager.Send s) {
        try {
            TapioProtocolHandle h = handle.orElseThrow(() -> new EndpointException(
                    "Internal error: Endpoint is in state Writing, but no association handle is present."));
            if (settings.LogSend && log().isDebugEnabled()) {
                log().debug("sending message RemoteMessage: [{}] to [{}]<+[{}] from [{}]",
                        s.message(), s.recipient(), s.recipient().path(),
                        s.senderOption().orElse(extendedSystem.deadLetters()));
            }
            ByteString pdu = constructPdu(s);
            int pduSize = pdu.size();
            if (pduSize > transport.maximumPayloadBytes()) {
                String reasonText = "Discarding oversized payload sent to " + s.recipient()
                        + ": max allowed size " + transport.maximumPayloadBytes()
                        + " bytes, actual size of encoded " + WrappedMessage.unwrap(s.message()).getClass()
                        + " was " + pduSize + " bytes.";
                log().error(new OversizedPayloadException(reasonText),
                        "Transient association error (association remains live)");
                extendedSystem.eventStream().publish(new Dropped(
                        s.message(),
                        reasonText,
                        s.senderOption().orElse(ActorRef.noSender),
                        s.recipient()));
                return true;
            }
            boolean ok = h.write(pdu);
            if (ok) {
                this.ackDeadlineNanos = newAckDeadlineNanos();
                this.lastAck = null;
            }
            return ok;
        } catch (NotSerializableException | IllegalArgumentException e) {
            log().error(e,
                    "Serializer not defined for message type [{}]. Transient association error (association remains live)",
                    WrappedMessage.unwrap(s.message()).getClass());
            return true;
        } catch (MessageSerializer.SerializationException e) {
            log().error(e, "{} Transient association error (association remains live)", e.getMessage());
            return true;
        } catch (EndpointException e) {
            failAndThrow(e, LogEvent.Level.ERROR);
            return false;
        } catch (Throwable e) {
            if (!NonFatal.apply(e)) {
                throw e;
            }
            failAndThrow(new EndpointException("Failed to write message to the transport", e), LogEvent.Level.ERROR);
            return false;
        }
    }

    private void flushAndStop() {
        trySendPureAck();
        this.stopReason = AssociationHandle.Shutdown.INSTANCE;
        getContext().stop(getSelf());
    }

    private void trySendPureAck() {
        if (handle.isPresent() && lastAck != null) {
            if (handle.get().write(TapioPduCodec.constructPureAck(lastAck))) {
                this.ackDeadlineNanos = newAckDeadlineNanos();
                this.lastAck = null;
            }
        }
    }

    private ActorRef startReadEndpoint(TapioProtocolHandle protoHandle) {
        String encodedRemote = URLEncoder.encode(remoteAddress.toString(), StandardCharsets.UTF_8);
        ActorRef newReader = getContext().watch(getContext().actorOf(
                RARP.INSTANCE.get(getContext().system()).configureDispatcher(
                        EndpointReader.props(
                                localAddress,
                                remoteAddress,
                                transport,
                                settings,
                                msgDispatch,
                                inbound,
                                protoHandle.handshakeInfo().uid(),
                                reliableDeliverySupervisor,
                                receiveBuffers,
                                protoHandle.inboundMessageDispatched()))
                        .withDeploy(Deploy.local),
                "endpointReader-" + encodedRemote + "-" + readerId.getAndIncrement()));
        protoHandle.readHandlerPromise().complete(new AssociationHandle.ActorHandleEventListener(newReader));
        return newReader;
    }

    private ByteString constructPdu(EndpointManager.Send s)
            throws NotSerializableException {
        TapioProtocolHandle h = handle.orElseThrow(() -> new EndpointException(
                "Internal error: No handle was present during serialization of outbound message."));
        Serialization.Information previous = Serialization.currentTransportInformation.get();
        Serialization.currentTransportInformation.set(
                new Serialization.Information(EndpointManager.canonicalAddress(h.localAddress()), extendedSystem));
        WireFormats.SerializedMessage serialized;
        try {
            serialized = MessageSerializer.serialize(extendedSystem, s.message());
        } finally {
            if (previous == null) {
                Serialization.currentTransportInformation.remove();
            } else {
                Serialization.currentTransportInformation.set(previous);
            }
        }
        return TapioPduCodec.constructMessage(
                s.recipient().localAddressToUse(),
                s.recipient(),
                serialized,
                s.senderOption(),
                s.seqOpt(),
                Optional.ofNullable(lastAck));
    }
}
