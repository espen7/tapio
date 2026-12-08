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

import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.remote.transport.netty.NettyTransport;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

/**
 * INTERNAL API：包装底层 {@link Transport} 并提供监听/关联拦截与协议 scheme 增强的抽象适配器基类。
 */
@InternalApi
public abstract class AbstractTransportAdapter implements Transport, SchemeAugmenter {

    protected final Transport wrappedTransport;
    protected final Executor ec;

    /**
     * 构造传输适配器。
     *
     * @param wrappedTransport 被包装的底层传输实现
     * @param ec 用于串联异步回调的执行器
     */
    protected AbstractTransportAdapter(Transport wrappedTransport, Executor ec) {
        this.wrappedTransport = wrappedTransport;
        this.ec = ec;
    }

    /** 返回本层协议头额外占用的开销字节数。 */
    protected abstract int maximumOverhead();

    /**
     * 拦截底层监听完成事件，返回注入给底层传输的关联事件监听器阶段。
     *
     * @param listenAddress 底层绑定的监听地址
     * @param listenerFuture 向上游暴露的事件监听器 future
     * @return 交给底层传输的监听器完成阶段
     */
    protected abstract CompletionStage<AssociationEventListener> interceptListen(
            Address listenAddress,
            CompletableFuture<AssociationEventListener> listenerFuture);

    /**
     * 拦截出站关联请求并由子类完成后续异步句柄 promise。
     *
     * @param remoteAddress 已剥离本层前缀的远端地址
     * @param statusPromise 出站关联结果 promise
     */
    protected abstract void interceptAssociate(
            Address remoteAddress,
            CompletableFuture<AssociationHandle> statusPromise);

    @Override
    public String schemeIdentifier() {
        return augmentScheme(wrappedTransport.schemeIdentifier());
    }

    @Override
    public boolean isResponsibleFor(Address address) {
        return wrappedTransport.isResponsibleFor(address);
    }

    @Override
    public int maximumPayloadBytes() {
        return wrappedTransport.maximumPayloadBytes() - maximumOverhead();
    }

    @Override
    public CompletionStage<ListenResult> listen() {
        CompletableFuture<AssociationEventListener> upstreamListenerPromise = new CompletableFuture<>();
        return wrappedTransport.listen().thenComposeAsync(lr -> {
            Address listenAddress = lr.listenAddress();
            CompletableFuture<AssociationEventListener> listenerPromise = lr.listenerPromise();
            return interceptListen(listenAddress, upstreamListenerPromise).thenApplyAsync(intercepted -> {
                listenerPromise.complete(intercepted);
                return new ListenResult(augmentScheme(listenAddress), upstreamListenerPromise);
            }, ec);
        }, ec);
    }

    /**
     * INTERNAL API：返回最底层驱动绑定的监听地址。
     *
     * @return 绑定地址，不支持时返回 {@code null}
     */
    public Address boundAddress() {
        if (wrappedTransport instanceof AbstractTransportAdapter adapter) {
            return adapter.boundAddress();
        }
        if (wrappedTransport instanceof NettyTransport netty) {
            return netty.boundAddress();
        }
        return null;
    }

    @Override
    public CompletionStage<AssociationHandle> associate(Address remoteAddress) {
        CompletableFuture<AssociationHandle> statusPromise = new CompletableFuture<>();
        interceptAssociate(removeScheme(remoteAddress), statusPromise);
        return statusPromise;
    }

    @Override
    public CompletionStage<Boolean> shutdown() {
        return wrappedTransport.shutdown();
    }
}
