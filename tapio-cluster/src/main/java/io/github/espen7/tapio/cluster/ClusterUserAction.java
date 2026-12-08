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
package io.github.espen7.tapio.cluster;

import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.annotation.InternalApi;

import java.io.Serial;

/**
 * INTERNAL API：由用户通过 {@link Cluster} 扩展发出的集群操作命令。
 */
@InternalApi
public final class ClusterUserAction {
    private ClusterUserAction() {
    }

    /** 发起加入目标地址节点所在集群的命令。 */
    public record JoinTo(Address address) {
    }

    /** 请求优雅离开集群命令。 */
    public record Leave(Address address) implements ClusterMessage {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 请求将目标节点临时标记为 Down 命令。 */
    public record Down(Address address) implements ClusterMessage {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 请求标记所有成员进入全集群关闭准备阶段命令。 */
    public static final class PrepareForShutdown implements ClusterMessage {
        @Serial
        private static final long serialVersionUID = 1L;
        public static final PrepareForShutdown INSTANCE = new PrepareForShutdown();

        private PrepareForShutdown() {
        }

        @Serial
        private Object readResolve() {
            return INSTANCE;
        }
    }
}
