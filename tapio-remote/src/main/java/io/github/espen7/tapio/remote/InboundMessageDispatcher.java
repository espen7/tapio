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

import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.InternalActorRef;
import io.github.espen7.tapio.annotation.InternalApi;

import java.util.Optional;

/**
 * INTERNAL API：入站远程消息本地派发策略契约。
 */
@InternalApi
public interface InboundMessageDispatcher {

    /**
     * 将反序列化或待解码的入站消息派发至本地目标 Actor。
     *
     * @param recipient 目标 Actor 引用
     * @param recipientAddress 接收方地址
     * @param serializedMessage 序列化载荷
     * @param senderOption 发送方引用
     */
    void dispatch(
            InternalActorRef recipient,
            Address recipientAddress,
            WireFormats.SerializedMessage serializedMessage,
            Optional<ActorRef> senderOption);
}
