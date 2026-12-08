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

import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.remote.RARP;
import io.github.espen7.tapio.remote.Remoting;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * INTERNAL API：通过独立管理 Actor 承接传输适配生命周期与关联控制的抽象传输适配器。
 */
@InternalApi
public abstract class ActorTransportAdapter extends AbstractTransportAdapter {

    /** 向 {@code /system/transports} 注册管理 Actor 时的默认 ask 超时。 */
    public static final Duration AskTimeout = Duration.ofSeconds(5);

    /**
     * 传输管理内部操作消息密封基接口。
     */
    public sealed interface TransportOperation extends NoSerializationVerificationNeeded
            permits ListenerRegistered, AssociateUnderlying, ListenUnderlying, DisassociateUnderlying {
    }

    /** 通知管理 Actor 上游关联监听器已就绪。 */
    public record ListenerRegistered(AssociationEventListener listener) implements TransportOperation {
    }

    /** 请求底层传输向指定地址发起出站关联。 */
    public record AssociateUnderlying(
            Address remoteAddress,
            CompletableFuture<AssociationHandle> statusPromise) implements TransportOperation {
    }

    /** 通知管理 Actor 开始监听，并关联上游监听器。 */
    public record ListenUnderlying(
            Address listenAddress,
            CompletableFuture<AssociationEventListener> upstreamListener) implements TransportOperation {
    }

    /** 请求关闭底层协议状态机并通知对端断开原因。 */
    public record DisassociateUnderlying(AssociationHandle.DisassociateInfo info)
            implements TransportOperation, DeadLetterSuppression {
    }

    protected final ActorSystem system;
    protected volatile ActorRef manager;

    /**
     * 构造基于 Actor 管理的传输适配器。
     *
     * @param wrappedTransport 底层传输
     * @param system 关联的 {@link ActorSystem}
     */
    protected ActorTransportAdapter(Transport wrappedTransport, ActorSystem system) {
        super(wrappedTransport, system.dispatchers().internalDispatcher());
        this.system = system;
    }

    /** 返回在 {@code /system/transports} 下创建的管理 Actor 名称。 */
    protected abstract String managerName();

    /** 返回管理 Actor 的 {@link Props}。 */
    protected abstract Props managerProps();

    private CompletionStage<ActorRef> registerManager() {
        return Patterns.ask(
                        system.actorSelection("/system/transports"),
                        new Remoting.RegisterTransportActor(managerProps(), managerName()),
                        AskTimeout)
                .thenApply(ref -> (ActorRef) ref);
    }

    @Override
    protected CompletionStage<AssociationEventListener> interceptListen(
            Address listenAddress,
            CompletableFuture<AssociationEventListener> listenerFuture) {
        return registerManager().thenApply(mgr -> {
            this.manager = mgr;
            mgr.tell(new ListenUnderlying(listenAddress, listenerFuture), ActorRef.noSender);
            return new ActorAssociationEventListener(mgr);
        });
    }

    @Override
    protected void interceptAssociate(Address remoteAddress, CompletableFuture<AssociationHandle> statusPromise) {
        manager.tell(new AssociateUnderlying(remoteAddress, statusPromise), ActorRef.noSender);
    }

    @Override
    public CompletionStage<Boolean> shutdown() {
        ActorRef mgr = this.manager;
        CompletionStage<Boolean> stopManager = mgr == null
                ? CompletableFuture.completedFuture(true)
                : Patterns.gracefulStop(mgr, RARP.INSTANCE.get(system).provider().remoteSettings().FlushWait)
                        .exceptionally(ignored -> false);
        return stopManager.thenComposeAsync(stopResult ->
                wrappedTransport.shutdown().thenApplyAsync(
                        wrappedStopResult -> stopResult && wrappedStopResult, ec), ec);
    }
}
