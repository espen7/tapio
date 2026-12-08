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
package io.github.espen7.tapio.util;

import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Dropped;

import java.util.HashMap;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * 供 Actor 内部按键分组缓冲消息的非线程安全映射容器。
 *
 * @param <I> 分组标识键类型
 */
public final class MessageBufferMap<I> {

    private final HashMap<I, MessageBuffer> bufferMap = new HashMap<>();

    /**
     * 判断映射是否为空。
     *
     * @return 若没有任何键存在返回 {@code true}
     */
    public boolean isEmpty() {
        return bufferMap.isEmpty();
    }

    /**
     * 判断映射是否非空。
     *
     * @return 若存在至少一个键返回 {@code true}
     */
    public boolean nonEmpty() {
        return !isEmpty();
    }

    /**
     * 返回当前存在缓冲区的键数量。
     *
     * @return 键数量
     */
    public int size() {
        return bufferMap.size();
    }

    /**
     * 返回所有键下已缓冲消息的总条数。
     *
     * @return 总消息数
     */
    public int totalSize() {
        int s = 0;
        for (MessageBuffer buffer : bufferMap.values()) {
            s += buffer.size();
        }
        return s;
    }

    private MessageBuffer getOrAddBuffer(I id) {
        MessageBuffer buffer = bufferMap.get(id);
        if (buffer == null) {
            MessageBuffer newBuffer = MessageBuffer.empty();
            bufferMap.put(id, newBuffer);
            return newBuffer;
        }
        return buffer;
    }

    /**
     * 确保指定键对应的缓冲区已存在。
     *
     * @param id 分组键
     */
    public void add(I id) {
        getOrAddBuffer(id);
    }

    /**
     * 向指定键对应的缓冲区追加消息及发送者。
     *
     * @param id 分组键
     * @param message 消息对象
     * @param ref 发送者引用
     */
    public void append(I id, Object message, ActorRef ref) {
        MessageBuffer buffer = getOrAddBuffer(id);
        buffer.append(message, ref);
    }

    /**
     * 移除指定键及其对应的消息缓冲区。
     *
     * @param id 分组键
     */
    public void remove(I id) {
        bufferMap.remove(id);
    }

    /**
     * 移除指定键的缓冲区，并为其中每条消息向 {@code deadLetters} 发布 {@link Dropped} 事件。
     *
     * @param id 分组键
     * @param reason 丢弃原因说明
     * @param deadLetters 系统死信引用
     * @return 被丢弃的消息条数
     */
    public int drop(I id, String reason, ActorRef deadLetters) {
        MessageBuffer entries = bufferMap.get(id);
        int dropped = 0;
        if (entries != null && entries.nonEmpty()) {
            entries.forEach((msg, ref) -> deadLetters.tell(new Dropped(msg, reason, ref, ActorRef.noSender), ActorRef.noSender));
            dropped = entries.size();
        }
        remove(id);
        return dropped;
    }

    /**
     * 判断映射中是否包含指定键。
     *
     * @param id 分组键
     * @return 包含返回 {@code true}
     */
    public boolean contains(I id) {
        return bufferMap.containsKey(id);
    }

    /**
     * 获取指定键对应的消息缓冲区，若不存在则返回新的空缓冲区。
     *
     * @param id 分组键
     * @return 对应缓冲区或空缓冲区
     */
    public MessageBuffer getOrEmpty(I id) {
        MessageBuffer buffer = bufferMap.get(id);
        return (buffer != null) ? buffer : MessageBuffer.empty();
    }

    /**
     * 遍历所有键及其对应消息缓冲区。
     *
     * @param f 处理键与缓冲区的消费函数
     */
    public void forEach(BiConsumer<I, MessageBuffer> f) {
        for (Map.Entry<I, MessageBuffer> entry : bufferMap.entrySet()) {
            f.accept(entry.getKey(), entry.getValue());
        }
    }
}
