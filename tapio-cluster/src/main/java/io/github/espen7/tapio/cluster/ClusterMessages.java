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

import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.remote.HeartbeatMessage;

import java.io.Serial;

/**
 * INTERNAL API：集群节点间心跳协议消息定义。
 */
@InternalApi
public final class ClusterMessages {
    private ClusterMessages() {
    }

    /** 集群节点间心跳请求。 */
    public record Heartbeat(io.github.espen7.tapio.actor.Address from, long sequenceNr, long creationTime)
            implements ClusterMessage, HeartbeatMessage, DeadLetterSuppression {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 集群节点间心跳响应。 */
    public record HeartbeatRsp(UniqueAddress from, long sequenceNr, long creationTime)
            implements ClusterMessage, HeartbeatMessage, DeadLetterSuppression {
        @Serial
        private static final long serialVersionUID = 1L;
    }
}
