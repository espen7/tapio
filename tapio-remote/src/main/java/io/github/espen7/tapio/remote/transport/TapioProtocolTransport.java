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
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.remote.RemoteSettings;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * INTERNAL API：在底层 {@link Transport} 之上通过 {@link TapioProtocolManager} 与
 * {@link ProtocolStateActor} FSM 实现握手、软状态心跳与协议级关闭的适配器。
 */
@InternalApi
public final class TapioProtocolTransport extends ActorTransportAdapter {

    private static final int TAPIO_OVERHEAD = 0;
    private static final AtomicInteger UNIQUE_ID = new AtomicInteger(0);

    /**
     * 携带可选拒绝 UID 约束的底层出站关联指令。
     *
     * @param remoteAddress 剥离协议前缀后的远端地址
     * @param statusPromise 出站句柄异步结果 promise
     * @param refuseUid 若对端握手 UID 等于此值则拒绝关联
     */
    public record AssociateUnderlyingRefuseUid(
            Address remoteAddress,
            CompletableFuture<AssociationHandle> statusPromise,
            Optional<Long> refuseUid) implements NoSerializationVerificationNeeded {
    }

    private final TapioProtocolSettings settings;
    private final String addedSchemeIdentifier;

    /**
     * 构造协议传输适配器。
     *
     * @param wrappedTransport 底层传输实例
     * @param system 所属 {@link ActorSystem}
     * @param settings 协议配置
     */
    public TapioProtocolTransport(
            Transport wrappedTransport,
            ActorSystem system,
            TapioProtocolSettings settings) {
        super(wrappedTransport, system);
        this.settings = settings;
        this.addedSchemeIdentifier = new RemoteSettings(system.settings().config()).ProtocolName;
    }

    @Override
    public String addedSchemeIdentifier() {
        return addedSchemeIdentifier;
    }

    @Override
    protected int maximumOverhead() {
        return TAPIO_OVERHEAD;
    }

    @Override
    public Address removeScheme(Address address) {
        String proto = address.protocol();
        if (addedSchemeIdentifier.equals(proto)) {
            return new Address(
                    wrappedTransport.schemeIdentifier(), address.system(), address.host(), address.port());
        }
        return super.removeScheme(address);
    }

    @Override
    protected String managerName() {
        return settings.ManagerNamePrefix + "." + wrappedTransport.schemeIdentifier() + UNIQUE_ID.getAndIncrement();
    }

    @Override
    protected Props managerProps() {
        return TapioProtocolManager.props(wrappedTransport, settings).withDeploy(Deploy.local);
    }

    @Override
    public CompletionStage<Boolean> managementCommand(Object cmd) {
        return wrappedTransport.managementCommand(cmd);
    }

    /**
     * 发起带可选拒绝 UID 校验的出站关联，并完成 Tapio 握手。
     *
     * @param remoteAddress 远端地址
     * @param refuseUid 若非空且对端握手 UID 与之相等则拒绝关联
     * @return 完成握手后的 {@link TapioProtocolHandle}
     */
    public CompletionStage<TapioProtocolHandle> associate(Address remoteAddress, Optional<Long> refuseUid) {
        CompletableFuture<AssociationHandle> statusPromise = new CompletableFuture<>();
        manager.tell(
                new AssociateUnderlyingRefuseUid(removeScheme(remoteAddress), statusPromise, refuseUid),
                ActorRef.noSender);
        return statusPromise.thenApply(h -> (TapioProtocolHandle) h);
    }
}
