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

import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.OneForOneStrategy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.SupervisorStrategy;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.sysmsg.SystemMessage;
import io.github.espen7.tapio.remote.transport.TapioProtocolHandle;
import io.github.espen7.tapio.remote.transport.TapioProtocolTransport;
import io.github.espen7.tapio.util.NonFatal;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;

/**
 * INTERNAL API：负责单个远端端点系统消息的可靠缓冲、顺序确认、选择性重传、门控与重连监管的 Actor。
 */
@InternalApi
public final class ReliableDeliverySupervisor extends AbstractLoggingActor {

    /** 解除门控指令。 */
    public static final class Ungate {
        public static final Ungate INSTANCE = new Ungate();

        private Ungate() {
        }
    }

    /** 强制重建出站写入链路指令。 */
    public static final class Reconnect {
        public static final Reconnect INSTANCE = new Reconnect();

        private Reconnect() {
        }
    }

    /** 周期尝试重传未确认系统消息的定时触发消息。 */
    public static final class AttemptSysMsgRedelivery {
        public static final AttemptSysMsgRedelivery INSTANCE = new AttemptSysMsgRedelivery();

        private AttemptSysMsgRedelivery() {
        }
    }

    /** {@link EndpointWriter} 完成出站握手后上报远端 UID 的通知。 */
    public record GotUid(long uid, Address remoteAddress) {
    }

    /** {@link EndpointReader} 附带自身系统 UID 上报对端 ACK 的通知。 */
    public record AckFromReader(long readerUid, Ack ack) implements NoSerializationVerificationNeeded {
    }

    /** 查询当前写端点是否处于空闲态的请求。 */
    public static final class IsIdle {
        public static final IsIdle INSTANCE = new IsIdle();

        private IsIdle() {
        }
    }

    /** 表示当前写端点处于空闲态的响应。 */
    public static final class Idle {
        public static final Idle INSTANCE = new Idle();

        private Idle() {
        }
    }

    /** 空闲超时过长（触发静默隔离）通知。 */
    public static final class TooLongIdle {
        public static final TooLongIdle INSTANCE = new TooLongIdle();

        private TooLongIdle() {
        }
    }

    /**
     * 创建 {@link ReliableDeliverySupervisor} 的 {@link Props}。
     */
    public static Props props(
            Optional<TapioProtocolHandle> handleOrActive,
            Address localAddress,
            Address remoteAddress,
            Optional<Long> refuseUid,
            TapioProtocolTransport transport,
            RemoteSettings settings,
            ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers) {
        return Props.create(ReliableDeliverySupervisor.class, () -> new ReliableDeliverySupervisor(
                handleOrActive, localAddress, remoteAddress, refuseUid, transport, settings, receiveBuffers));
    }

    private final Address localAddress;
    private final Address remoteAddress;
    private final Optional<Long> refuseUid;
    private final TapioProtocolTransport transport;
    private final RemoteSettings settings;
    private final ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers;
    private final Cancellable autoResendTimer;

    private Optional<TapioProtocolHandle> currentHandle;
    private AckedSendBuffer<EndpointManager.Send> resendBuffer;
    private long seqCounter;
    private ActorRef writer;
    private Optional<Long> uid;
    private Long bailoutAtNanos;
    private Cancellable maxSilenceTimer;
    private boolean uidConfirmed;

    private ReliableDeliverySupervisor(
            Optional<TapioProtocolHandle> handleOrActive,
            Address localAddress,
            Address remoteAddress,
            Optional<Long> refuseUid,
            TapioProtocolTransport transport,
            RemoteSettings settings,
            ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers) {
        this.localAddress = localAddress;
        this.remoteAddress = remoteAddress;
        this.refuseUid = refuseUid;
        this.transport = transport;
        this.settings = settings;
        this.receiveBuffers = receiveBuffers;
        this.currentHandle = handleOrActive;
        reset();
        this.uid = handleOrActive.map(h -> h.handshakeInfo().uid());
        this.uidConfirmed = uid.isPresent() && !uid.equals(refuseUid);
        if (uid.isPresent() && uid.equals(refuseUid)) {
            throw new HopelessAssociation(
                    localAddress,
                    remoteAddress,
                    uid,
                    new IllegalStateException(
                            "The remote system [" + remoteAddress + "] has a UID [" + uid.get()
                                    + "] that has been quarantined. Association aborted."));
        }
        this.writer = createWriter();
        this.autoResendTimer = getContext().system().scheduler().scheduleWithFixedDelay(
                settings.SysResendTimeout,
                settings.SysResendTimeout,
                getSelf(),
                AttemptSysMsgRedelivery.INSTANCE,
                getContext().dispatcher(),
                getSelf());
    }

    private void reset() {
        this.resendBuffer = new AckedSendBuffer<>(settings.SysMsgBufferSize);
        this.seqCounter = 0L;
        this.bailoutAtNanos = null;
    }

    private void prepareForReconnect() {
        this.currentHandle = Optional.empty();
        this.uidConfirmed = false;
    }

    private SeqNo nextSeq() {
        long tmp = seqCounter;
        seqCounter += 1L;
        return new SeqNo(tmp);
    }

    @Override
    public SupervisorStrategy supervisorStrategy() {
        return new OneForOneStrategy(false, cause -> {
            if (cause instanceof AssociationProblem) {
                return SupervisorStrategy.Directive.Escalate;
            }
            if (!NonFatal.apply(cause)) {
                return SupervisorStrategy.Directive.Escalate;
            }
            String causedBy = cause.getCause() == null ? "" : "Caused by: [" + cause.getCause().getMessage() + "]";
            log().warning(
                    "Association with remote system [{}] has failed, address is now gated for [{}] ms. Reason: [{}] {}",
                    remoteAddress,
                    settings.RetryGateClosedFor.toMillis(),
                    cause.getMessage(),
                    causedBy);
            uidConfirmed = false;
            if ((!resendBuffer.nacked().isEmpty() || !resendBuffer.nonAcked().isEmpty()) && bailoutAtNanos == null) {
                bailoutAtNanos = System.nanoTime() + settings.InitialSysMsgDeliveryTimeout.toNanos();
            }
            getContext().become(gated(false, false));
            currentHandle = Optional.empty();
            getContext().parent().tell(new EndpointWriter.StoppedReading(getSelf()), getSelf());
            return SupervisorStrategy.Directive.Stop;
        });
    }

    @Override
    public void postStop() {
        for (EndpointManager.Send s : resendBuffer.nacked()) {
            getContext().system().deadLetters().tell(s.withoutSeq(), ActorRef.noSender);
        }
        for (EndpointManager.Send s : resendBuffer.nonAcked()) {
            getContext().system().deadLetters().tell(s.withoutSeq(), ActorRef.noSender);
        }
        receiveBuffers.remove(new EndpointManager.Link(localAddress, remoteAddress));
        autoResendTimer.cancel();
        if (maxSilenceTimer != null) {
            maxSilenceTimer.cancel();
            maxSilenceTimer = null;
        }
    }

    @Override
    public void postRestart(Throwable reason) {
        throw new IllegalStateException(
                "BUG: ReliableDeliverySupervisor has been attempted to be restarted. This must not happen.");
    }

    @Override
    public Receive createReceive() {
        return active();
    }

    private Receive active() {
        return receiveBuilder()
                .match(EndpointWriter.FlushAndStop.class, ignored -> {
                    resendAll();
                    writer.tell(EndpointWriter.FlushAndStop.INSTANCE, getSelf());
                    getContext().become(flushWait());
                })
                .match(IsIdle.class, ignored -> { })
                .match(EndpointManager.Send.class, this::handleSend)
                .match(AckFromReader.class, a -> handleAck(a.readerUid(), a.ack()))
                .match(Ack.class, ignored -> { })
                .match(AttemptSysMsgRedelivery.class, ignored -> {
                    if (uidConfirmed) {
                        resendAll();
                    }
                })
                .match(Terminated.class, ignored -> {
                    currentHandle = Optional.empty();
                    getContext().parent().tell(new EndpointWriter.StoppedReading(getSelf()), getSelf());
                    if (!resendBuffer.nonAcked().isEmpty() || !resendBuffer.nacked().isEmpty()) {
                        getContext().system().scheduler().scheduleOnce(
                                settings.SysResendTimeout,
                                getSelf(),
                                AttemptSysMsgRedelivery.INSTANCE,
                                getContext().dispatcher(),
                                getSelf());
                    }
                    goToIdle();
                })
                .match(GotUid.class, g -> {
                    bailoutAtNanos = null;
                    getContext().parent().tell(g, getSelf());
                    uidConfirmed = true;
                    if (uid.isPresent() && uid.get() != g.uid()) {
                        reset();
                    }
                    uid = Optional.of(g.uid());
                    resendAll();
                })
                .match(EndpointWriter.StopReading.class, s -> writer.tell(s, getSender()))
                .match(Reconnect.class, ignored -> {
                    prepareForReconnect();
                    getContext().stop(writer);
                    getContext().become(gated(false, true));
                })
                .match(EndpointWriter.ResumeReading.class,
                        ignored -> writer.tell(EndpointWriter.ResumeReading.INSTANCE, getSelf()))
                .match(Ungate.class, ignored -> { })
                .build();
    }

    private Receive gated(boolean writerTerminated, boolean earlyUngateRequested) {
        return gated(writerTerminated, earlyUngateRequested, false);
    }

    private Receive gated(boolean writerTerminated, boolean earlyUngateRequested, boolean resumeReadingRequested) {
        return receiveBuilder()
                .match(Terminated.class, ignored -> !writerTerminated, ignored -> {
                    getContext().become(gated(true, earlyUngateRequested, resumeReadingRequested));
                    if (earlyUngateRequested) {
                        getSelf().tell(Ungate.INSTANCE, getSelf());
                    } else {
                        getContext().system().scheduler().scheduleOnce(
                                settings.RetryGateClosedFor,
                                getSelf(),
                                Ungate.INSTANCE,
                                getContext().dispatcher(),
                                getSelf());
                    }
                })
                .match(IsIdle.class, ignored -> getSender().tell(Idle.INSTANCE, getSelf()))
                .match(Ungate.class, ignored -> {
                    if (!writerTerminated) {
                        getContext().become(gated(false, true, resumeReadingRequested));
                    } else if (!resendBuffer.nonAcked().isEmpty() || !resendBuffer.nacked().isEmpty()) {
                        if (bailoutAtNanos != null && System.nanoTime() - bailoutAtNanos >= 0L) {
                            throw new HopelessAssociation(
                                    localAddress,
                                    remoteAddress,
                                    uid,
                                    new TimeoutException(
                                            "Delivery of system messages timed out and they were dropped."));
                        }
                        this.writer = createWriter();
                        goToActive();
                    } else if (resumeReadingRequested) {
                        this.writer = createWriter();
                        goToActive();
                    } else {
                        goToIdle();
                    }
                })
                .match(AttemptSysMsgRedelivery.class, ignored -> { })
                .match(EndpointManager.Send.class,
                        s -> s.message() instanceof SystemMessage,
                        s -> tryBuffer(s.withSeq(nextSeq())))
                .match(EndpointManager.Send.class,
                        s -> getContext().system().deadLetters().tell(s, getSender()))
                .match(EndpointWriter.FlushAndStop.class, ignored -> getContext().stop(getSelf()))
                .match(EndpointWriter.ResumeReading.class, ignored -> {
                    if (!writerTerminated) {
                        writer.tell(EndpointWriter.ResumeReading.INSTANCE, getSelf());
                        getContext().become(gated(false, true, true));
                    } else {
                        this.writer = createWriter();
                        goToActive();
                    }
                })
                .match(EndpointWriter.StopReading.class, s -> {
                    if (resumeReadingRequested) {
                        getContext().become(gated(writerTerminated, earlyUngateRequested, false));
                    }
                    s.replyTo().tell(new EndpointWriter.StoppedReading(s.writer()), getSelf());
                })
                .match(Reconnect.class, ignored -> {
                    prepareForReconnect();
                    if (writerTerminated) {
                        if (resumeReadingRequested) {
                            getContext().become(gated(true, earlyUngateRequested, false));
                        }
                        getSelf().tell(Ungate.INSTANCE, getSelf());
                    } else {
                        getContext().stop(writer);
                        getContext().become(gated(false, true, false));
                    }
                })
                .build();
    }

    private Receive idle() {
        return receiveBuilder()
                .match(IsIdle.class, ignored -> getSender().tell(Idle.INSTANCE, getSelf()))
                .match(EndpointManager.Send.class, s -> {
                    this.writer = createWriter();
                    handleSend(s);
                    goToActive();
                })
                .match(AttemptSysMsgRedelivery.class, ignored -> {
                    if (!resendBuffer.nacked().isEmpty() || !resendBuffer.nonAcked().isEmpty()) {
                        this.writer = createWriter();
                        goToActive();
                    }
                })
                .match(TooLongIdle.class, ignored -> {
                    throw new HopelessAssociation(
                            localAddress,
                            remoteAddress,
                            uid,
                            new TimeoutException("Remote system has been silent for too long. (more than "
                                    + settings.QuarantineSilentSystemTimeout + ")"));
                })
                .match(EndpointWriter.FlushAndStop.class, ignored -> getContext().stop(getSelf()))
                .match(EndpointWriter.ResumeReading.class, ignored -> {
                    this.writer = createWriter();
                    goToActive();
                })
                .match(EndpointWriter.StopReading.class, s ->
                        s.replyTo().tell(new EndpointWriter.StoppedReading(s.writer()), getSelf()))
                .match(Reconnect.class, ignored -> prepareForReconnect())
                .match(Ungate.class, ignored -> { })
                .build();
    }

    private Receive flushWait() {
        return receiveBuilder()
                .match(IsIdle.class, ignored -> { })
                .match(Terminated.class, ignored -> {
                    this.resendBuffer = new AckedSendBuffer<>(0);
                    getContext().stop(getSelf());
                })
                .match(EndpointWriter.ResumeReading.class, ignored -> { })
                .matchAny(ignored -> { })
                .build();
    }

    private void goToIdle() {
        if (maxSilenceTimer == null && settings.QuarantineSilentSystemTimeout.compareTo(Duration.ZERO) > 0) {
            try {
                maxSilenceTimer = getContext().system().scheduler().scheduleOnce(
                        settings.QuarantineSilentSystemTimeout,
                        getSelf(),
                        TooLongIdle.INSTANCE,
                        getContext().dispatcher(),
                        getSelf());
            } catch (IllegalArgumentException e) {
                log().warning(
                        "Too long quarantine-after-silence configuration value, idle timer is not scheduled. {}",
                        e.getMessage());
            }
        }
        getContext().become(idle());
    }

    private void goToActive() {
        if (maxSilenceTimer != null) {
            maxSilenceTimer.cancel();
            maxSilenceTimer = null;
        }
        getContext().become(active());
    }

    private void handleSend(EndpointManager.Send send) {
        if (send.message() instanceof SystemMessage) {
            EndpointManager.Send sequencedSend = send.withSeq(nextSeq());
            tryBuffer(sequencedSend);
            if (uidConfirmed && resendBuffer.nonAcked().size() <= settings.SysResendLimit) {
                writer.tell(sequencedSend, getSelf());
            }
        } else {
            writer.tell(send, getSelf());
        }
    }

    private void resendNacked() {
        for (EndpointManager.Send s : resendBuffer.nacked()) {
            writer.tell(s, getSelf());
        }
    }

    private void resendAll() {
        resendNacked();
        List<EndpointManager.Send> nonAcked = resendBuffer.nonAcked();
        int limit = Math.min(settings.SysResendLimit, nonAcked.size());
        for (int i = 0; i < limit; i++) {
            writer.tell(nonAcked.get(i), getSelf());
        }
    }

    private void handleAck(long readerUid, Ack ack) {
        if (uidConfirmed && uid.isPresent() && uid.get() == readerUid) {
            if (ack.cumulativeAck().compareTo(resendBuffer.maxSeq()) > 0) {
                log().warning(
                        "Ignoring stale system message acknowledgement from remote system [{}]. "
                                + "Highest SEQ so far was [{}] but cumulative ACK is [{}].",
                        remoteAddress, resendBuffer.maxSeq(), ack.cumulativeAck());
                return;
            }
            try {
                this.resendBuffer = resendBuffer.acknowledge(ack);
            } catch (Throwable e) {
                if (!NonFatal.apply(e)) {
                    throw e;
                }
                throw new HopelessAssociation(
                        localAddress,
                        remoteAddress,
                        uid,
                        new IllegalStateException(
                                "Error encountered while processing system message acknowledgement buffer: "
                                        + resendBuffer + " ack: " + ack,
                                e));
            }
            resendNacked();
        }
    }

    private void tryBuffer(EndpointManager.Send s) {
        try {
            this.resendBuffer = resendBuffer.buffer(s);
        } catch (Throwable e) {
            if (!NonFatal.apply(e)) {
                throw e;
            }
            throw new HopelessAssociation(localAddress, remoteAddress, uid, e);
        }
    }

    private ActorRef createWriter() {
        return getContext().watch(getContext().actorOf(
                RARP.INSTANCE.get(getContext().system()).configureDispatcher(
                        EndpointWriter.props(
                                currentHandle,
                                localAddress,
                                remoteAddress,
                                refuseUid,
                                transport,
                                settings,
                                receiveBuffers,
                                Optional.of(getSelf())))
                        .withDeploy(Deploy.local),
                "endpointWriter"));
    }
}
