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

import io.github.espen7.tapio.annotation.InternalApi;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * INTERNAL API：发送端不可变系统消息重传缓冲区，保存未确认消息并在收到 {@link Ack} 后清理或收集需重传条目。
 *
 * @param <T> 带顺序号的消息类型
 * @param capacity 缓冲区允许保存的最大未确认消息数
 * @param nonAcked 尚未被累积确认的消息列表
 * @param nacked 被显式 NACK 等待重传的消息列表
 * @param maxSeq 已写入缓冲区的最大顺序号
 */
@InternalApi
public record AckedSendBuffer<T extends HasSequenceNumber>(
        int capacity,
        List<T> nonAcked,
        List<T> nacked,
        SeqNo maxSeq) {

    /**
     * 规范化构造发送缓冲区。
     */
    public AckedSendBuffer {
        nonAcked = nonAcked == null ? List.of() : List.copyOf(nonAcked);
        nacked = nacked == null ? List.of() : List.copyOf(nacked);
        maxSeq = Objects.requireNonNull(maxSeq, "maxSeq");
    }

    /**
     * 构造指定容量的空发送缓冲区。
     *
     * @param capacity 最大容量
     */
    public AckedSendBuffer(int capacity) {
        this(capacity, List.of(), List.of(), new SeqNo(-1L));
    }

    /**
     * 根据收到的 {@link Ack} 更新已确认与待重传消息集合。
     *
     * @param ack 对端返回的确认信息
     * @return 更新后的缓冲区；若 {@code cumulativeAck > maxSeq}（过期 ACK）则原样返回 {@code this}
     * @throws ResendUnfulfillableException 若任何 NACK 对应的消息已丢失无法重传
     */
    public AckedSendBuffer<T> acknowledge(Ack ack) {
        if (ack.cumulativeAck().compareTo(maxSeq) > 0) {
            return this;
        }
        List<T> newNacked;
        if (ack.nacks().isEmpty()) {
            newNacked = List.of();
        } else {
            newNacked = new ArrayList<>();
            for (T m : nacked) {
                if (ack.nacks().contains(m.seq())) {
                    newNacked.add(m);
                }
            }
            for (T m : nonAcked) {
                if (ack.nacks().contains(m.seq())) {
                    newNacked.add(m);
                }
            }
            if (newNacked.size() < ack.nacks().size()) {
                throw new ResendUnfulfillableException();
            }
        }

        List<T> remainingNonAcked = new ArrayList<>();
        for (T m : nonAcked) {
            if (m.seq().compareTo(ack.cumulativeAck()) > 0) {
                remainingNonAcked.add(m);
            }
        }
        return new AckedSendBuffer<>(capacity, remainingNonAcked, newNacked, maxSeq);
    }

    /**
     * 将新消息按单调递增顺序号加入缓冲区。
     *
     * @param msg 待缓冲消息
     * @return 更新后的缓冲区
     * @throws IllegalArgumentException 若顺序号不单调递增
     * @throws ResendBufferCapacityReachedException 若未确认队列已达容量上限
     */
    public AckedSendBuffer<T> buffer(T msg) {
        if (msg.seq().compareTo(maxSeq) <= 0) {
            throw new IllegalArgumentException(
                    "Sequence number must be monotonic. Received [" + msg.seq() + "] "
                            + "which is smaller than [" + maxSeq + "]");
        }
        if (nonAcked.size() == capacity) {
            throw new ResendBufferCapacityReachedException(capacity);
        }
        List<T> next = new ArrayList<>(nonAcked.size() + 1);
        next.addAll(nonAcked);
        next.add(msg);
        return new AckedSendBuffer<>(capacity, next, nacked, msg.seq());
    }

    @Override
    public String toString() {
        String seqs = nonAcked.stream().map(m -> m.seq().toString()).collect(Collectors.joining(", ", "{", "}"));
        return "[" + maxSeq + " " + seqs + "]";
    }
}
