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

import com.google.protobuf.ByteString;
import io.github.espen7.tapio.actor.AbstractFSM;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.FSM;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Status;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.event.Logging;
import io.github.espen7.tapio.event.LoggingAdapter;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.remote.FailureDetector;
import io.github.espen7.tapio.remote.RARP;

import java.util.ArrayDeque;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;

/**
 * INTERNAL API：管理单条 Tapio 协议关联（出站或入站）的握手、心跳、失效检测与生命周期收尾的 FSM Actor。
 */
@InternalApi
public final class ProtocolStateActor
        extends AbstractFSM<ProtocolStateActor.AssociationState, ProtocolStateActor.ProtocolStateData>
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    /**
     * 协议关联有限状态集合。
     */
    public enum AssociationState {
        /** 底层传输尚未完成建立（仅出站初始阶段）。 */
        Closed,
        /** 底层已连接，正在等待 Tapio {@code ASSOCIATE} 握手回应。 */
        WaitHandshake,
        /** 握手成功，连接进入可用读写状态。 */
        Open
    }

    /** 心跳周期定时器触发消息。 */
    public static final class HeartbeatTimer implements NoSerializationVerificationNeeded {
        public static final HeartbeatTimer INSTANCE = new HeartbeatTimer();

        private HeartbeatTimer() {
        }
    }

    /** 握手超时定时器触发消息。 */
    public static final class HandshakeTimer implements NoSerializationVerificationNeeded {
        public static final HandshakeTimer INSTANCE = new HandshakeTimer();

        private HandshakeTimer() {
        }
    }

    /** 底层出站连接句柄就绪消息。 */
    public record Handle(AssociationHandle handle) implements NoSerializationVerificationNeeded {
    }

    /** 上层读取监听器注册完成消息。 */
    public record HandleListenerRegistered(AssociationHandle.HandleEventListener listener)
            implements NoSerializationVerificationNeeded {
    }

    /** 状态机超时停止原因载荷。 */
    public record TimeoutReason(String errorMessage) {
    }

    /** 对端 UID 被本地隔离时使用的停止原因哨兵。 */
    public static final class ForbiddenUidReason {
        public static final ForbiddenUidReason INSTANCE = new ForbiddenUidReason();

        private ForbiddenUidReason() {
        }
    }

    private CompletableFuture<AssociationHandle> outboundAssociateFuture;

    /**
     * 协议状态机内部携带的数据密封基接口。
     */
    public sealed interface ProtocolStateData permits InitialProtocolStateData,
            OutboundUnderlyingAssociated, InboundAssociateRetry, AssociatedWaitHandler, ListenerReady {
    }

    /** 入站收到 Associate 后底层繁忙、正在重试发送 Associate 应答的状态数据。 */
    public record InboundAssociateRetry(
            Transport.AssociationEventListener associationListener,
            AssociationHandle wrappedHandle,
            TapioPduCodec.HandshakeInfo handshakeInfo) implements ProtocolStateData {
    }

    private static final class RetryInboundAssociate implements NoSerializationVerificationNeeded {
        private static final RetryInboundAssociate INSTANCE = new RetryInboundAssociate();

        private RetryInboundAssociate() {
        }
    }

    /** 初始状态数据标记子接口。 */
    public sealed interface InitialProtocolStateData extends ProtocolStateData
            permits OutboundUnassociated, InboundUnassociated {
    }

    /** 出站尚未连上底层传输时的状态数据。 */
    public record OutboundUnassociated(
            Address remoteAddress,
            CompletableFuture<AssociationHandle> statusPromise,
            Transport transport) implements InitialProtocolStateData {
    }

    /** 出站已连接底层传输、等待握手响应时的状态数据。 */
    public record OutboundUnderlyingAssociated(
            CompletableFuture<AssociationHandle> statusPromise,
            AssociationHandle wrappedHandle) implements ProtocolStateData {
    }

    /** 入站已接入底层传输、等待握手发起时的状态数据。 */
    public record InboundUnassociated(
            Transport.AssociationEventListener associationListener,
            AssociationHandle wrappedHandle) implements InitialProtocolStateData {
    }

    /** 握手已完成但上层尚未注册读取监听器时的状态数据（期间载荷入队缓存）。 */
    public record AssociatedWaitHandler(
            CompletableFuture<AssociationHandle.HandleEventListener> handleListener,
            AssociationHandle wrappedHandle,
            Queue<ByteString> queue) implements ProtocolStateData {
    }

    /** 上层监听器已就绪、可直接透传载荷时的状态数据。 */
    public record ListenerReady(
            AssociationHandle.HandleEventListener listener,
            AssociationHandle wrappedHandle) implements ProtocolStateData {
    }

    private static final String HANDSHAKE_TIMER_KEY = "handshake-timer";
    private static final String HEARTBEAT_TIMER_KEY = "heartbeat-timer";
    private static final String ASSOCIATE_RETRY_KEY = "associate-retry";

    /** 创建出站 {@link ProtocolStateActor} 的 {@link Props}。 */
    public static Props outboundProps(
            TapioPduCodec.HandshakeInfo handshakeInfo,
            Address remoteAddress,
            CompletableFuture<AssociationHandle> statusPromise,
            Transport transport,
            TapioProtocolSettings settings,
            FailureDetector failureDetector,
            Optional<Long> refuseUid) {
        return Props.create(ProtocolStateActor.class, () -> new ProtocolStateActor(
                new OutboundUnassociated(remoteAddress, statusPromise, transport),
                handshakeInfo,
                refuseUid,
                settings,
                failureDetector)).withDeploy(Deploy.local);
    }

    /** 创建入站 {@link ProtocolStateActor} 的 {@link Props}。 */
    public static Props inboundProps(
            TapioPduCodec.HandshakeInfo handshakeInfo,
            AssociationHandle wrappedHandle,
            Transport.AssociationEventListener associationListener,
            TapioProtocolSettings settings,
            FailureDetector failureDetector) {
        return Props.create(ProtocolStateActor.class, () -> new ProtocolStateActor(
                new InboundUnassociated(associationListener, wrappedHandle),
                handshakeInfo,
                Optional.empty(),
                settings,
                failureDetector)).withDeploy(Deploy.local);
    }

    private final TapioPduCodec.HandshakeInfo localHandshakeInfo;
    private final Optional<Long> refuseUid;
    private final TapioProtocolSettings settings;
    private final FailureDetector failureDetector;
    private final Address localAddress;
    private final LoggingAdapter log;

    private ProtocolStateActor(
            InitialProtocolStateData initialData,
            TapioPduCodec.HandshakeInfo localHandshakeInfo,
            Optional<Long> refuseUid,
            TapioProtocolSettings settings,
            FailureDetector failureDetector) {
        this.localHandshakeInfo = Objects.requireNonNull(localHandshakeInfo, "localHandshakeInfo");
        this.refuseUid = Objects.requireNonNull(refuseUid, "refuseUid");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.failureDetector = Objects.requireNonNull(failureDetector, "failureDetector");
        this.localAddress = localHandshakeInfo.origin();
        this.log = Logging.getLogger(getContext().getSystem(), getSelf().path().toString(), ProtocolStateActor.class);

        switch (initialData) {
            case OutboundUnassociated d -> {
                CompletionStage<AssociationHandle> rawAssoc = d.transport().associate(d.remoteAddress());
                this.outboundAssociateFuture = rawAssoc.toCompletableFuture();
                CompletionStage<Object> assocFuture = rawAssoc.thenApply(h -> (Object) new Handle(h));
                Patterns.pipe(assocFuture, getContext().dispatcher()).to(getSelf());
                startWith(AssociationState.Closed, d);
            }
            case InboundUnassociated d -> {
                d.wrappedHandle().readHandlerPromise()
                        .complete(new AssociationHandle.ActorHandleEventListener(getSelf()));
                startWith(AssociationState.WaitHandshake, d);
            }
        }

        initHandshakeTimer();

        when(AssociationState.Closed, stateFunction()
                .matchEvent(Status.Failure.class, (fail, data) -> {
                    if (data instanceof OutboundUnassociated u) {
                        u.statusPromise().completeExceptionally(fail.cause());
                    }
                    return stop();
                })
                .matchEvent(Handle.class, (h, data) -> {
                    if (data instanceof OutboundUnassociated u) {
                        AssociationHandle wrappedHandle = h.handle();
                        wrappedHandle.readHandlerPromise()
                                .complete(new AssociationHandle.ActorHandleEventListener(getSelf()));
                        if (sendAssociate(wrappedHandle, localHandshakeInfo)) {
                            failureDetector.heartbeat();
                            initHeartbeatTimer();
                            return goTo(AssociationState.WaitHandshake)
                                    .using(new OutboundUnderlyingAssociated(u.statusPromise(), wrappedHandle));
                        }
                        startSingleTimer(
                                ASSOCIATE_RETRY_KEY,
                                h,
                                RARP.INSTANCE.get(getContext().getSystem()).provider().remoteSettings().BackoffPeriod);
                        return stay().using(new OutboundUnderlyingAssociated(u.statusPromise(), wrappedHandle));
                    }
                    if (data instanceof OutboundUnderlyingAssociated assoc) {
                        if (sendAssociate(h.handle(), localHandshakeInfo)) {
                            failureDetector.heartbeat();
                            initHeartbeatTimer();
                            return goTo(AssociationState.WaitHandshake);
                        }
                        startSingleTimer(
                                ASSOCIATE_RETRY_KEY,
                                h,
                                RARP.INSTANCE.get(getContext().getSystem()).provider().remoteSettings().BackoffPeriod);
                        return stay();
                    }
                    return stay();
                })
                .matchEvent(AssociationHandle.Disassociated.class, (dis, data) -> {
                    if (data instanceof OutboundUnderlyingAssociated) {
                        return stop(new FSM.Failure(dis.info()));
                    }
                    return stay();
                })
                .matchEvent(AssociationHandle.InboundPayload.class, (ip, data) -> {
                    if (data instanceof OutboundUnderlyingAssociated) {
                        TapioPduCodec.TapioPdu pdu = decodePdu(ip.payload());
                        if (pdu instanceof TapioPduCodec.Disassociate dis) {
                            return stop(new FSM.Failure(dis.reason()));
                        }
                    }
                    return stay();
                })
                .matchEvent(ActorTransportAdapter.DisassociateUnderlying.class, (dis, data) -> stop())
                .matchEvent(HandshakeTimer.class, (t, data) -> {
                    if (data instanceof OutboundUnassociated u) {
                        String errMsg = "No response from remote for outbound association. "
                                + "Associate timed out after [" + settings.HandshakeTimeout.toMillis() + " ms].";
                        u.statusPromise().completeExceptionally(new TimeoutException(errMsg));
                        return stop(new FSM.Failure(new TimeoutReason(errMsg)));
                    }
                    if (data instanceof OutboundUnderlyingAssociated u) {
                        String errMsg = "No response from remote for outbound association. "
                                + "Associate timed out after [" + settings.HandshakeTimeout.toMillis() + " ms].";
                        u.statusPromise().completeExceptionally(new TimeoutException(errMsg));
                        return stop(new FSM.Failure(new TimeoutReason(errMsg)));
                    }
                    return stay();
                })
                .matchAnyEvent((ev, data) -> stay()));

        when(AssociationState.WaitHandshake, stateFunction()
                .matchEvent(AssociationHandle.Disassociated.class,
                        (dis, data) -> stop(new FSM.Failure(dis.info())))
                .matchEvent(ActorTransportAdapter.DisassociateUnderlying.class, (dis, data) -> {
                    if (data instanceof OutboundUnderlyingAssociated out) {
                        sendDisassociate(out.wrappedHandle(), dis.info());
                    } else if (data instanceof InboundUnassociated in) {
                        sendDisassociate(in.wrappedHandle(), dis.info());
                    } else if (data instanceof InboundAssociateRetry retry) {
                        sendDisassociate(retry.wrappedHandle(), dis.info());
                    }
                    return stop();
                })
                .matchEvent(AssociationHandle.InboundPayload.class,
                        (ip, data) -> handleWaitHandshakePayload(ip, data))
                .matchEvent(RetryInboundAssociate.class, (r, data) -> {
                    if (data instanceof InboundAssociateRetry retry) {
                        if (sendAssociate(retry.wrappedHandle(), localHandshakeInfo)) {
                            failureDetector.heartbeat();
                            initHeartbeatTimer();
                            cancelTimer(HANDSHAKE_TIMER_KEY);
                            return goTo(AssociationState.Open).using(new AssociatedWaitHandler(
                                    notifyInboundHandler(
                                            retry.wrappedHandle(), retry.handshakeInfo(), retry.associationListener()),
                                    retry.wrappedHandle(),
                                    new ArrayDeque<>()));
                        }
                        startSingleTimer(
                                ASSOCIATE_RETRY_KEY,
                                RetryInboundAssociate.INSTANCE,
                                RARP.INSTANCE.get(getContext().getSystem()).provider().remoteSettings().BackoffPeriod);
                        return stay();
                    }
                    return stay();
                })
                .matchEvent(HeartbeatTimer.class, (t, data) -> {
                    if (data instanceof OutboundUnderlyingAssociated assoc) {
                        return handleTimers(assoc.wrappedHandle());
                    }
                    return stay();
                })
                .matchEvent(HandshakeTimer.class, (t, data) -> handleHandshakeTimeout(data)));

        when(AssociationState.Open, stateFunction()
                .matchEvent(AssociationHandle.Disassociated.class,
                        (dis, data) -> stop(new FSM.Failure(dis.info())))
                .matchEvent(AssociationHandle.InboundPayload.class,
                        (ip, data) -> handleOpenPayload(ip, data))
                .matchEvent(HeartbeatTimer.class, (t, data) -> {
                    if (data instanceof AssociatedWaitHandler wait) {
                        return handleTimers(wait.wrappedHandle());
                    }
                    if (data instanceof ListenerReady ready) {
                        return handleTimers(ready.wrappedHandle());
                    }
                    return stay();
                })
                .matchEvent(ActorTransportAdapter.DisassociateUnderlying.class, (dis, data) -> {
                    AssociationHandle handle = switch (data) {
                        case ListenerReady lr -> lr.wrappedHandle();
                        case AssociatedWaitHandler wait -> wait.wrappedHandle();
                        default -> throw new TapioProtocolException(
                                "unhandled message in state Open(DisassociateUnderlying) with type ["
                                        + safeClassName(data) + "]");
                    };
                    sendDisassociate(handle, dis.info());
                    return stop();
                })
                .matchEvent(HandleListenerRegistered.class, (reg, data) -> {
                    if (data instanceof AssociatedWaitHandler wait) {
                        ByteString p;
                        while ((p = wait.queue().poll()) != null) {
                            reg.listener().notify(new AssociationHandle.InboundPayload(p));
                        }
                        return stay().using(new ListenerReady(reg.listener(), wait.wrappedHandle()));
                    }
                    return stay();
                }));

        onTransition((from, to) -> {
        });

        onTermination(this::handleTermination);
        initialize();
    }

    private FSM.State<AssociationState, ProtocolStateData> handleWaitHandshakePayload(
            AssociationHandle.InboundPayload ip, ProtocolStateData data) {
        TapioPduCodec.TapioPdu pdu = decodePdu(ip.payload());
        if (data instanceof OutboundUnderlyingAssociated out) {
            CompletableFuture<AssociationHandle> statusPromise = out.statusPromise();
            AssociationHandle wrappedHandle = out.wrappedHandle();
            return switch (pdu) {
                case TapioPduCodec.Associate assoc -> {
                    TapioPduCodec.HandshakeInfo info = assoc.info();
                    if (refuseUid.isPresent() && refuseUid.get() == info.uid()) {
                        sendDisassociate(wrappedHandle, AssociationHandle.Quarantined.INSTANCE);
                        yield stop(new FSM.Failure(ForbiddenUidReason.INSTANCE));
                    }
                    failureDetector.heartbeat();
                    cancelTimer(HANDSHAKE_TIMER_KEY);
                    yield goTo(AssociationState.Open).using(new AssociatedWaitHandler(
                            notifyOutboundHandler(wrappedHandle, info, statusPromise),
                            wrappedHandle,
                            new ArrayDeque<>()));
                }
                case TapioPduCodec.Disassociate dis -> stop(new FSM.Failure(dis.reason()));
                default -> {
                    if (log.isDebugEnabled()) {
                        log.debug(
                                "Sending disassociate to [{}] because unexpected message of type [{}] was received during handshake",
                                wrappedHandle, pdu.getClass().getName());
                    }
                    sendDisassociate(wrappedHandle, AssociationHandle.Unknown.INSTANCE);
                    yield stop();
                }
            };
        }
        if (data instanceof InboundUnassociated in) {
            Transport.AssociationEventListener associationHandler = in.associationListener();
            AssociationHandle wrappedHandle = in.wrappedHandle();
            return switch (pdu) {
                case TapioPduCodec.Disassociate dis -> stop(new FSM.Failure(dis.reason()));
                case TapioPduCodec.Associate assoc -> {
                    TapioPduCodec.HandshakeInfo info = assoc.info();
                    if (sendAssociate(wrappedHandle, localHandshakeInfo)) {
                        failureDetector.heartbeat();
                        initHeartbeatTimer();
                        cancelTimer(HANDSHAKE_TIMER_KEY);
                        yield goTo(AssociationState.Open).using(new AssociatedWaitHandler(
                                notifyInboundHandler(wrappedHandle, info, associationHandler),
                                wrappedHandle,
                                new ArrayDeque<>()));
                    }
                    startSingleTimer(
                            ASSOCIATE_RETRY_KEY,
                            RetryInboundAssociate.INSTANCE,
                            RARP.INSTANCE.get(getContext().getSystem()).provider().remoteSettings().BackoffPeriod);
                    yield stay().using(new InboundAssociateRetry(associationHandler, wrappedHandle, info));
                }
                default -> {
                    if (log.isDebugEnabled()) {
                        log.debug(
                                "Sending disassociate to [{}] because unexpected message of type [{}] was received while unassociated",
                                wrappedHandle, pdu.getClass().getName());
                    }
                    sendDisassociate(wrappedHandle, AssociationHandle.Unknown.INSTANCE);
                    yield stop();
                }
            };
        }
        if (data instanceof InboundAssociateRetry) {
            if (pdu instanceof TapioPduCodec.Disassociate dis) {
                return stop(new FSM.Failure(dis.reason()));
            }
            return stay();
        }
        return stay();
    }

    private FSM.State<AssociationState, ProtocolStateData> handleOpenPayload(
            AssociationHandle.InboundPayload ip, ProtocolStateData data) {
        TapioPduCodec.TapioPdu pdu = decodePdu(ip.payload());
        return switch (pdu) {
            case TapioPduCodec.Disassociate dis -> stop(new FSM.Failure(dis.reason()));
            case TapioPduCodec.Heartbeat ignored -> {
                failureDetector.heartbeat();
                yield stay();
            }
            case TapioPduCodec.Payload payload -> {
                failureDetector.heartbeat();
                if (data instanceof AssociatedWaitHandler wait) {
                    wait.queue().offer(payload.bytes());
                    yield stay();
                }
                if (data instanceof ListenerReady ready) {
                    ready.listener().notify(new AssociationHandle.InboundPayload(payload.bytes()));
                    yield stay();
                }
                throw new TapioProtocolException(
                        "unhandled message in state Open(InboundPayload) with type [" + safeClassName(data) + "]");
            }
            case TapioPduCodec.Associate ignored -> stay();
        };
    }

    private FSM.State<AssociationState, ProtocolStateData> handleHandshakeTimeout(ProtocolStateData data) {
        if (data instanceof OutboundUnderlyingAssociated out) {
            if (log.isDebugEnabled()) {
                log.debug(
                        "Sending disassociate to [{}] because handshake timed out for outbound association after [{}] ms.",
                        out.wrappedHandle(), settings.HandshakeTimeout.toMillis());
            }
            sendDisassociate(out.wrappedHandle(), AssociationHandle.Unknown.INSTANCE);
            return stop(new FSM.Failure(new TimeoutReason(
                    "No response from remote for outbound association. Handshake timed out after ["
                            + settings.HandshakeTimeout.toMillis() + " ms].")));
        }
        if (data instanceof InboundUnassociated in) {
            if (log.isDebugEnabled()) {
                log.debug(
                        "Sending disassociate to [{}] because handshake timed out for inbound association after [{}] ms.",
                        in.wrappedHandle(), settings.HandshakeTimeout.toMillis());
            }
            sendDisassociate(in.wrappedHandle(), AssociationHandle.Unknown.INSTANCE);
            return stop(new FSM.Failure(new TimeoutReason(
                    "No response from remote for inbound association. Handshake timed out after ["
                            + settings.HandshakeTimeout.toMillis() + " ms].")));
        }
        if (data instanceof InboundAssociateRetry retry) {
            if (log.isDebugEnabled()) {
                log.debug(
                        "Sending disassociate to [{}] because handshake timed out for inbound association after [{}] ms.",
                        retry.wrappedHandle(), settings.HandshakeTimeout.toMillis());
            }
            sendDisassociate(retry.wrappedHandle(), AssociationHandle.Unknown.INSTANCE);
            return stop(new FSM.Failure(new TimeoutReason(
                    "No response from remote for inbound association. Handshake timed out after ["
                            + settings.HandshakeTimeout.toMillis() + " ms].")));
        }
        return stay();
    }

    private void initHeartbeatTimer() {
        startTimerWithFixedDelay(HEARTBEAT_TIMER_KEY, HeartbeatTimer.INSTANCE, settings.TransportHeartBeatInterval);
    }

    private void initHandshakeTimer() {
        startSingleTimer(HANDSHAKE_TIMER_KEY, HandshakeTimer.INSTANCE, settings.HandshakeTimeout);
    }

    private FSM.State<AssociationState, ProtocolStateData> handleTimers(AssociationHandle wrappedHandle) {
        if (failureDetector.isAvailable()) {
            sendHeartbeat(wrappedHandle);
            return stay();
        }
        if (log.isDebugEnabled()) {
            log.debug("Sending disassociate to [{}] because failure detector triggered in state [{}]",
                    wrappedHandle, stateName());
        }
        sendDisassociate(wrappedHandle, AssociationHandle.Unknown.INSTANCE);
        return stop(new FSM.Failure(new TimeoutReason(
                "No response from remote. Transport failure detector triggered. (internal state was "
                        + stateName() + ")")));
    }

    private static String safeClassName(Object obj) {
        return obj == null ? "null" : obj.getClass().getName();
    }

    @Override
    public void postStop() throws Exception {
        cancelTimer(HEARTBEAT_TIMER_KEY);
        super.postStop();
    }

    private void handleTermination(FSM.StopEvent<AssociationState, ProtocolStateData> ev) {
        FSM.Reason reason = ev.reason();
        ProtocolStateData data = ev.stateData();
        switch (data) {
            case OutboundUnassociated u -> {
                Exception cause = (reason instanceof FSM.Failure(Object c)
                        && c instanceof AssociationHandle.DisassociateInfo info)
                        ? disassociateException(info)
                        : new TapioProtocolException("Transport disassociated before handshake finished");
                u.statusPromise().completeExceptionally(cause);
                if (outboundAssociateFuture != null) {
                    String disReason = disassociationReason(reason);
                    outboundAssociateFuture.thenAccept(handle -> {
                        if (handle != null) {
                            handle.disassociate(disReason, log);
                        }
                    });
                }
            }
            case OutboundUnderlyingAssociated out -> {
                Exception cause;
                if (reason instanceof FSM.Failure(Object c)) {
                    if (c instanceof TimeoutReason(String errMsg)) {
                        cause = new TapioProtocolException(errMsg);
                    } else if (c instanceof AssociationHandle.DisassociateInfo info) {
                        cause = disassociateException(info);
                    } else if (c instanceof ForbiddenUidReason) {
                        cause = new Transport.InvalidAssociationException(
                                "The remote system has a UID that has been quarantined. Association aborted.", null);
                    } else {
                        cause = new TapioProtocolException("Transport disassociated before handshake finished");
                    }
                } else {
                    cause = new TapioProtocolException("Transport disassociated before handshake finished");
                }
                out.statusPromise().completeExceptionally(cause);
                out.wrappedHandle().disassociate(disassociationReason(reason), log);
            }
            case AssociatedWaitHandler wait -> {
                AssociationHandle.Disassociated disNotification = toDisassociated(reason);
                wait.handleListener().thenAccept(listener -> {
                    if (listener != null) {
                        listener.notify(disNotification);
                    }
                });
                wait.wrappedHandle().disassociate(disassociationReason(reason), log);
            }
            case ListenerReady ready -> {
                ready.listener().notify(toDisassociated(reason));
                ready.wrappedHandle().disassociate(disassociationReason(reason), log);
            }
            case InboundUnassociated in ->
                    in.wrappedHandle().disassociate(disassociationReason(reason), log);
            case InboundAssociateRetry retry ->
                    retry.wrappedHandle().disassociate(disassociationReason(reason), log);
        }
    }

    private static AssociationHandle.Disassociated toDisassociated(FSM.Reason reason) {
        if (reason instanceof FSM.Failure(Object c) && c instanceof AssociationHandle.DisassociateInfo info) {
            return new AssociationHandle.Disassociated(info);
        }
        return new AssociationHandle.Disassociated(AssociationHandle.Unknown.INSTANCE);
    }

    private static Exception disassociateException(AssociationHandle.DisassociateInfo info) {
        return switch (info) {
            case AssociationHandle.Unknown ignored ->
                    new TapioProtocolException("The remote system explicitly disassociated (reason unknown).");
            case AssociationHandle.Shutdown ignored -> new Transport.InvalidAssociationException(
                    "The remote system refused the association because it is shutting down.", null);
            case AssociationHandle.Quarantined ignored -> new Transport.InvalidAssociationException(
                    "The remote system has quarantined this system. No further associations to the remote "
                            + "system are possible until this system is restarted.", null);
        };
    }

    @Override
    protected void logTermination(FSM.Reason reason) {
        if (reason instanceof FSM.Failure(Object cause)) {
            if (cause instanceof AssociationHandle.DisassociateInfo || cause instanceof ForbiddenUidReason) {
                return;
            }
            if (cause instanceof TimeoutReason(String errorMessage)) {
                log.info(errorMessage);
                return;
            }
        }
        super.logTermination(reason);
    }

    private void listenForListenerRegistration(CompletableFuture<AssociationHandle.HandleEventListener> promise) {
        Patterns.pipe(promise.thenApply(HandleListenerRegistered::new), getContext().dispatcher()).to(getSelf());
    }

    private CompletableFuture<AssociationHandle.HandleEventListener> notifyOutboundHandler(
            AssociationHandle wrappedHandle,
            TapioPduCodec.HandshakeInfo handshakeInfo,
            CompletableFuture<AssociationHandle> statusPromise) {
        CompletableFuture<AssociationHandle.HandleEventListener> readHandlerPromise = new CompletableFuture<>();
        listenForListenerRegistration(readHandlerPromise);
        statusPromise.complete(new TapioProtocolHandle(
                localAddress,
                wrappedHandle.remoteAddress(),
                readHandlerPromise,
                wrappedHandle,
                handshakeInfo,
                getSelf(),
                settings.TapioScheme));
        return readHandlerPromise;
    }

    private CompletableFuture<AssociationHandle.HandleEventListener> notifyInboundHandler(
            AssociationHandle wrappedHandle,
            TapioPduCodec.HandshakeInfo handshakeInfo,
            Transport.AssociationEventListener associationListener) {
        CompletableFuture<AssociationHandle.HandleEventListener> readHandlerPromise = new CompletableFuture<>();
        listenForListenerRegistration(readHandlerPromise);
        associationListener.notify(new Transport.InboundAssociation(new TapioProtocolHandle(
                localAddress,
                handshakeInfo.origin(),
                readHandlerPromise,
                wrappedHandle,
                handshakeInfo,
                getSelf(),
                settings.TapioScheme)));
        return readHandlerPromise;
    }

    private TapioPduCodec.TapioPdu decodePdu(ByteString pdu) {
        try {
            return TapioPduCodec.decodePdu(pdu);
        } catch (Throwable e) {
            throw new TapioProtocolException(
                    "Error while decoding incoming Tapio PDU of length: " + pdu.size(), e);
        }
    }

    private boolean sendHeartbeat(AssociationHandle wrappedHandle) {
        try {
            return wrappedHandle.write(TapioPduCodec.constructHeartbeat());
        } catch (Throwable e) {
            throw new TapioProtocolException("Error writing HEARTBEAT to transport", e);
        }
    }

    private void sendDisassociate(AssociationHandle wrappedHandle, AssociationHandle.DisassociateInfo info) {
        try {
            wrappedHandle.write(TapioPduCodec.constructDisassociate(info));
        } catch (Throwable e) {
            throw new TapioProtocolException("Error writing DISASSOCIATE to transport", e);
        }
    }

    private boolean sendAssociate(AssociationHandle wrappedHandle, TapioPduCodec.HandshakeInfo info) {
        try {
            return wrappedHandle.write(TapioPduCodec.constructAssociate(info));
        } catch (Throwable e) {
            throw new TapioProtocolException("Error writing ASSOCIATE to transport", e);
        }
    }

    private static String disassociationReason(FSM.Reason reason) {
        return switch (reason) {
            case FSM.Normal ignored -> "the ProtocolStateActor was stopped normally";
            case FSM.Shutdown ignored -> "the ProtocolStateActor was shutdown";
            case FSM.Failure(Object ex) -> "the ProtocolStateActor failed: " + ex;
        };
    }
}
