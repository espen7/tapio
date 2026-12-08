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
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.event.LogEvent;
import io.github.espen7.tapio.remote.transport.Transport;
import io.github.espen7.tapio.util.NonFatal;

/**
 * INTERNAL API：{@link EndpointWriter} 与 {@link EndpointReader} 的公共 Actor 基类，提供生命周期事件发布能力。
 */
@InternalApi
public abstract class EndpointActor extends AbstractLoggingActor {

    protected final Address localAddress;
    protected final Address remoteAddress;
    protected final Transport transport;
    protected final RemoteSettings settings;
    protected final EventPublisher eventPublisher;

    /**
     * 构造端点 Actor。
     *
     * @param localAddress 本地规范地址
     * @param remoteAddress 远端规范地址
     * @param transport 所属传输实现
     * @param settings 远程配置
     */
    protected EndpointActor(
            Address localAddress,
            Address remoteAddress,
            Transport transport,
            RemoteSettings settings) {
        this.localAddress = localAddress;
        this.remoteAddress = remoteAddress;
        this.transport = transport;
        this.settings = settings;
        this.eventPublisher = new EventPublisher(
                getContext().system(), log(), settings.RemoteLifecycleEventsLogLevel);
    }

    /** 返回当前关联是否为入站方向。 */
    protected abstract boolean inbound();

    /** 发布关联错误生命周期事件。 */
    protected final void publishError(Throwable reason, LogEvent.Level logLevel) {
        tryPublish(new AssociationErrorEvent(reason, localAddress, remoteAddress, inbound(), logLevel));
    }

    /** 发布关联断开生命周期事件。 */
    protected final void publishDisassociated() {
        tryPublish(new DisassociatedEvent(localAddress, remoteAddress, inbound()));
    }

    private void tryPublish(AssociationEvent ev) {
        try {
            eventPublisher.notifyListeners(ev);
        } catch (Throwable e) {
            if (!NonFatal.apply(e)) {
                throw e;
            }
            log().error(e, "Unable to publish error event to EventStream.");
        }
    }
}
