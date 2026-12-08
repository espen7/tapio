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
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.remote.transport.AssociationHandle;
import io.github.espen7.tapio.remote.transport.TapioPduCodec;
import io.github.espen7.tapio.remote.transport.Transport;
import io.github.espen7.tapio.util.NonFatal;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * INTERNAL API：负责从 {@link AssociationHandle} 解码入站载荷、维护系统消息接收重排缓冲区、
 * 回传 ACK/NACK 并支持被动连接读取暂停与恢复的端点 Actor。
 */
@InternalApi
public final class EndpointReader extends EndpointActor {

    /**
     * 创建 {@link EndpointReader} 的 {@link Props}。
     */
    public static Props props(
            Address localAddress,
            Address remoteAddress,
            Transport transport,
            RemoteSettings settings,
            InboundMessageDispatcher msgDispatch,
            boolean inbound,
            long uid,
            Optional<ActorRef> reliableDeliverySupervisor,
            ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers,
            AtomicBoolean inboundMessageDispatched) {
        return Props.create(EndpointReader.class, () -> new EndpointReader(
                localAddress,
                remoteAddress,
                transport,
                settings,
                msgDispatch,
                inbound,
                uid,
                reliableDeliverySupervisor,
                receiveBuffers,
                inboundMessageDispatched));
    }

    private final InboundMessageDispatcher msgDispatch;
    private final boolean inbound;
    private final long uid;
    private final Optional<ActorRef> reliableDeliverySupervisor;
    private final ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers;
    private final AtomicBoolean inboundMessageDispatched;
    private final RemoteActorRefProvider provider;
    private final List<TapioPduCodec.DecodedMessage> suspendedMessages = new ArrayList<>();

    private AckedReceiveBuffer<TapioPduCodec.DecodedMessage> ackedReceiveBuffer = new AckedReceiveBuffer<>();

    private EndpointReader(
            Address localAddress,
            Address remoteAddress,
            Transport transport,
            RemoteSettings settings,
            InboundMessageDispatcher msgDispatch,
            boolean inbound,
            long uid,
            Optional<ActorRef> reliableDeliverySupervisor,
            ConcurrentHashMap<EndpointManager.Link, EndpointManager.ResendState> receiveBuffers,
            AtomicBoolean inboundMessageDispatched) {
        super(localAddress, remoteAddress, transport, settings);
        this.msgDispatch = msgDispatch;
        this.inbound = inbound;
        this.uid = uid;
        this.reliableDeliverySupervisor = reliableDeliverySupervisor;
        this.receiveBuffers = receiveBuffers;
        this.inboundMessageDispatched = inboundMessageDispatched;
        this.provider = RARP.INSTANCE.get(getContext().system()).provider();
    }

    @Override
    protected boolean inbound() {
        return inbound;
    }

    @Override
    public void preStart() {
        EndpointManager.ResendState saved = receiveBuffers.get(new EndpointManager.Link(localAddress, remoteAddress));
        if (saved != null && saved.uid() == uid) {
            this.ackedReceiveBuffer = saved.buffer();
            deliverAndAck();
        }
    }

    @Override
    public void postStop() {
        saveState();
    }

    private void saveState() {
        EndpointManager.Link key = new EndpointManager.Link(localAddress, remoteAddress);
        EndpointManager.ResendState current = new EndpointManager.ResendState(uid, ackedReceiveBuffer);
        while (true) {
            EndpointManager.ResendState expected = receiveBuffers.get(key);
            if (expected == null) {
                if (receiveBuffers.putIfAbsent(key, current) == null) {
                    return;
                }
            } else {
                EndpointManager.ResendState merged = expected.uid() == uid
                        ? new EndpointManager.ResendState(uid, expected.buffer().mergeFrom(current.buffer()))
                        : current;
                if (receiveBuffers.replace(key, expected, merged)) {
                    return;
                }
            }
        }
    }

    @Override
    public Receive createReceive() {
        return reading();
    }

    private Receive reading() {
        return receiveBuilder()
                .match(AssociationHandle.Disassociated.class, d -> handleDisassociated(d.info()))
                .match(AssociationHandle.InboundPayload.class,
                        ip -> ip.payload().size() <= transport.maximumPayloadBytes(),
                        ip -> {
                            TapioPduCodec.DecodedContainer decoded = tryDecodeMessageAndAck(ip.payload());
                            if (decoded.ack().isPresent() && reliableDeliverySupervisor.isPresent()) {
                                reliableDeliverySupervisor.get().tell(
                                        new ReliableDeliverySupervisor.AckFromReader(uid, decoded.ack().get()),
                                        getSelf());
                            }
                            if (decoded.message().isPresent()) {
                                TapioPduCodec.DecodedMessage msg = decoded.message().get();
                                if (msg.reliableDeliveryEnabled()) {
                                    this.ackedReceiveBuffer = ackedReceiveBuffer.receive(msg);
                                    deliverAndAck();
                                } else {
                                    dispatchMessage(msg);
                                }
                            }
                        })
                .match(AssociationHandle.InboundPayload.class, oversized -> log().error(
                        new OversizedPayloadException(
                                "Discarding oversized payload received: max allowed size ["
                                        + transport.maximumPayloadBytes()
                                        + "] bytes, actual size [" + oversized.payload().size() + "] bytes."),
                        "Transient error while reading from association (association remains live)"))
                .match(EndpointWriter.StopReading.class, sr -> {
                    saveState();
                    getContext().become(notReading());
                    sr.replyTo().tell(new EndpointWriter.StoppedReading(sr.writer()), getSelf());
                })
                .match(EndpointWriter.ResumeReading.class, ignored -> { })
                .build();
    }

    private Receive notReading() {
        return receiveBuilder()
                .match(AssociationHandle.Disassociated.class, d -> handleDisassociated(d.info()))
                .match(EndpointWriter.StopReading.class,
                        sr -> sr.replyTo().tell(new EndpointWriter.StoppedReading(sr.writer()), getSelf()))
                .match(EndpointWriter.ResumeReading.class, ignored -> {
                    for (TapioPduCodec.DecodedMessage msg : suspendedMessages) {
                        dispatchMessage(msg);
                    }
                    suspendedMessages.clear();
                    getContext().become(reading());
                })
                .match(AssociationHandle.InboundPayload.class,
                        ip -> ip.payload().size() <= transport.maximumPayloadBytes(),
                        ip -> {
                            TapioPduCodec.DecodedContainer decoded = tryDecodeMessageAndAck(ip.payload());
                            if (decoded.ack().isPresent() && reliableDeliverySupervisor.isPresent()) {
                                reliableDeliverySupervisor.get().tell(
                                        new ReliableDeliverySupervisor.AckFromReader(uid, decoded.ack().get()),
                                        getSelf());
                            }
                            if (decoded.message().isPresent()) {
                                TapioPduCodec.DecodedMessage msg = decoded.message().get();
                                if (!msg.reliableDeliveryEnabled()) {
                                    if (suspendedMessages.size() < settings.PassiveConnectionBufferSize) {
                                        suspendedMessages.add(msg);
                                    } else if (log().isWarningEnabled()) {
                                        log().warning(
                                                "Discarding inbound message to [{}] in read-only association to [{}] "
                                                        + "because the passive connection buffer of [{}] messages is full.",
                                                msg.recipient(), remoteAddress, settings.PassiveConnectionBufferSize);
                                    }
                                }
                            }
                        })
                .match(AssociationHandle.InboundPayload.class, oversized -> log().error(
                        new OversizedPayloadException(
                                "Discarding oversized payload received in read-only association: max allowed size ["
                                        + transport.maximumPayloadBytes()
                                        + "] bytes, actual size [" + oversized.payload().size() + "] bytes."),
                        "Transient error while reading from association (association remains live)"))
                .matchAny(ignored -> { })
                .build();
    }

    private void handleDisassociated(AssociationHandle.DisassociateInfo info) {
        switch (info) {
            case AssociationHandle.Unknown ignored -> getContext().stop(getSelf());
            case AssociationHandle.Shutdown ignored -> throw new ShutDownAssociation(
                    localAddress,
                    remoteAddress,
                    new Transport.InvalidAssociationException(
                            "The remote system terminated the association because it is shutting down.", null));
            case AssociationHandle.Quarantined ignored -> throw new InvalidAssociation(
                    localAddress,
                    remoteAddress,
                    new Transport.InvalidAssociationException(
                            "The remote system has quarantined this system. No further associations "
                                    + "to the remote system are possible until this system is restarted.",
                            null),
                    Optional.of(AssociationHandle.Quarantined.INSTANCE));
        }
    }

    private void deliverAndAck() {
        AckedReceiveBuffer.ExtractResult<TapioPduCodec.DecodedMessage> res = ackedReceiveBuffer.extractDeliverable();
        this.ackedReceiveBuffer = res.updated();
        getContext().parent().tell(new EndpointWriter.OutboundAck(res.ack()), getSelf());
        for (TapioPduCodec.DecodedMessage m : res.deliverable()) {
            dispatchMessage(m);
        }
    }

    private void dispatchMessage(TapioPduCodec.DecodedMessage msg) {
        try {
            inboundMessageDispatched.set(true);
            msgDispatch.dispatch(
                    msg.recipient(),
                    msg.recipientAddress(),
                    msg.serializedMessage(),
                    msg.senderOption());
        } catch (Throwable e) {
            if (!NonFatal.apply(e)) {
                throw e;
            }
            WireFormats.SerializedMessage sm = msg.serializedMessage();
            log().warning(
                    "Could not deserialize message with serializer id [{}] and manifest [{}]. "
                            + "Transient association error (association remains live). {}",
                    sm.serializerId(),
                    sm.messageManifest() == null ? "" : sm.messageManifest().toStringUtf8(),
                    e.getMessage());
        }
    }

    private TapioPduCodec.DecodedContainer tryDecodeMessageAndAck(ByteString pdu) {
        try {
            return TapioPduCodec.decodeMessage(pdu, provider, localAddress);
        } catch (Throwable e) {
            if (!NonFatal.apply(e)) {
                throw e;
            }
            throw new EndpointException("Error while decoding incoming Tapio PDU", e);
        }
    }
}
