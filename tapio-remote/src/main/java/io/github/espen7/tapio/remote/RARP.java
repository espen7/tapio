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

import io.github.espen7.tapio.actor.AbstractExtensionId;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Extension;
import io.github.espen7.tapio.actor.ExtensionId;
import io.github.espen7.tapio.actor.ExtensionIdProvider;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;

/**
 * INTERNAL API：在 Actor 内部便捷访问 {@link RemoteActorRefProvider} 及其 Dispatcher 配置的扩展。
 */
@InternalApi
public final class RARP extends AbstractExtensionId<RARP.RarpExt> implements ExtensionIdProvider {

    /** 单例扩展 ID。 */
    public static final RARP INSTANCE = new RARP();

    private RARP() {
    }

    /**
     * 持有 {@link RemoteActorRefProvider} 引用的扩展载体。
     *
     * @param provider 关联的远程 Provider
     */
    public record RarpExt(RemoteActorRefProvider provider) implements Extension {

        /**
         * 为远程内部 Actor 的 {@link Props} 应用配置的 Dispatcher。
         *
         * @param props 原始 Props
         * @return 应用 Dispatcher 后的 Props
         */
        public Props configureDispatcher(Props props) {
            return provider.remoteSettings().configureDispatcher(props);
        }
    }

    @Override
    public ExtensionId<RarpExt> lookup() {
        return INSTANCE;
    }

    @Override
    public RarpExt createExtension(ExtendedActorSystem system) {
        return new RarpExt((RemoteActorRefProvider) ((ExtendedActorSystem) system).provider());
    }
}
