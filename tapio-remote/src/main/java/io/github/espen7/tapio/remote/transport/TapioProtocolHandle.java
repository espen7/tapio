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
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.event.LoggingAdapter;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * INTERNAL API：Tapio 协议层的逻辑关联句柄，委托 {@link ProtocolStateActor} 管理协议关闭并通过底层句柄透传载荷。
 */
@InternalApi
public final class TapioProtocolHandle extends AbstractTransportAdapterHandle {

    private final CompletableFuture<HandleEventListener> readHandlerPromise;
    private final TapioPduCodec.HandshakeInfo handshakeInfo;
    private final ActorRef stateActor;
    private volatile AtomicBoolean inboundMessageDispatched = new AtomicBoolean(false);

    /**
     * 构造协议句柄。
     *
     * @param originalLocalAddress 底层本地地址
     * @param originalRemoteAddress 底层远端地址
     * @param readHandlerPromise 入站载荷监听器 promise
     * @param wrappedHandle 底层传输句柄
     * @param handshakeInfo 对端握手信息
     * @param stateActor 关联的 {@link ProtocolStateActor}
     * @param addedSchemeIdentifier 协议 scheme 前缀
     */
    public TapioProtocolHandle(
            Address originalLocalAddress,
            Address originalRemoteAddress,
            CompletableFuture<HandleEventListener> readHandlerPromise,
            AssociationHandle wrappedHandle,
            TapioPduCodec.HandshakeInfo handshakeInfo,
            ActorRef stateActor,
            String addedSchemeIdentifier) {
        super(originalLocalAddress, originalRemoteAddress, wrappedHandle, addedSchemeIdentifier);
        this.readHandlerPromise = readHandlerPromise;
        this.handshakeInfo = handshakeInfo;
        this.stateActor = stateActor;
    }

    /**
     * 返回对端握手信息。
     *
     * @return 握手信息
     */
    public TapioPduCodec.HandshakeInfo handshakeInfo() {
        return handshakeInfo;
    }

    /**
     * 返回关联的 {@link ProtocolStateActor} 引用。
     *
     * @return 协议状态机 ActorRef
     */
    public ActorRef stateActor() {
        return stateActor;
    }

    /**
     * 返回是否已有业务消息经此句柄派发至本地节点。
     *
     * @return 共享原子标志
     */
    public AtomicBoolean inboundMessageDispatched() {
        return inboundMessageDispatched;
    }

    /**
     * 设置共享的入站派发原子标志（用于被动只读句柄接管时延续统计状态）。
     *
     * @param inboundMessageDispatched 原子标志
     */
    public void setInboundMessageDispatched(AtomicBoolean inboundMessageDispatched) {
        this.inboundMessageDispatched = inboundMessageDispatched;
    }

    @Override
    public CompletableFuture<HandleEventListener> readHandlerPromise() {
        return readHandlerPromise;
    }

    @Override
    public boolean write(ByteString payload) {
        return wrappedHandle.write(TapioPduCodec.constructPayload(payload));
    }

    @Override
    public void disassociate(String reason, LoggingAdapter log) {
        super.disassociate(reason, log);
        stateActor.tell(new ActorTransportAdapter.DisassociateUnderlying(Unknown.INSTANCE), ActorRef.noSender);
    }

    /**
     * 向协议状态机发送指定原因的断开指令。
     *
     * @param info 断开原因
     * @param log 日志适配器
     */
    public void disassociate(DisassociateInfo info, LoggingAdapter log) {
        super.disassociate(info.toString(), log);
        stateActor.tell(new ActorTransportAdapter.DisassociateUnderlying(info), ActorRef.noSender);
    }
}
