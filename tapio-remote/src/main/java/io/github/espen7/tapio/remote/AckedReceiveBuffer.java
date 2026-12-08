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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * INTERNAL API：接收端不可变系统消息重排缓冲区，支持乱序缓存、按序投递提取与跨重连状态合并。
 *
 * @param <T> 带顺序号的消息类型
 * @param lastDelivered 最近一次按序投递成功的顺序号
 * @param cumulativeAck 迄今为止收到的最高顺序号
 * @param buf 按顺序号升序排列的待投递消息集合
 */
@InternalApi
public record AckedReceiveBuffer<T extends HasSequenceNumber>(
        SeqNo lastDelivered,
        SeqNo cumulativeAck,
        NavigableSet<T> buf) {

    private static <T extends HasSequenceNumber> NavigableSet<T> sortedCopy(Iterable<T> items) {
        TreeSet<T> set = new TreeSet<>(Comparator.comparing(HasSequenceNumber::seq));
        for (T item : items) {
            set.add(item);
        }
        return Collections.unmodifiableNavigableSet(set);
    }

    /**
     * 提炼结果三元组，对应 Pekko {@code extractDeliverable} 返回值。
     *
     * @param updated 提取后剩余的接收缓冲区
     * @param deliverable 本次可按序安全投递的消息列表
     * @param ack 需回传给发送端的累积确认与空洞 NACK 信息
     * @param <T> 带顺序号的消息类型
     */
    public record ExtractResult<T extends HasSequenceNumber>(
            AckedReceiveBuffer<T> updated,
            List<T> deliverable,
            Ack ack) {
    }

    /**
     * 规范化构造接收缓冲区。
     */
    public AckedReceiveBuffer {
        lastDelivered = Objects.requireNonNull(lastDelivered, "lastDelivered");
        cumulativeAck = Objects.requireNonNull(cumulativeAck, "cumulativeAck");
        buf = buf == null
                ? Collections.unmodifiableNavigableSet(new TreeSet<>(Comparator.comparing(HasSequenceNumber::seq)))
                : sortedCopy(buf);
    }

    /**
     * 构造初始空接收缓冲区。
     */
    public AckedReceiveBuffer() {
        this(new SeqNo(-1L), new SeqNo(-1L), null);
    }

    /**
     * 接收一条带序号消息并存入乱序缓冲区（若顺序号不高于 {@code lastDelivered} 或已存在则仅更新 {@code cumulativeAck}）。
     *
     * @param arrivedMsg 到达的消息
     * @return 更新后的接收缓冲区
     */
    public AckedReceiveBuffer<T> receive(T arrivedMsg) {
        SeqNo nextCum = arrivedMsg.seq().compareTo(cumulativeAck) >= 0 ? arrivedMsg.seq() : cumulativeAck;
        NavigableSet<T> nextBuf = buf;
        if (arrivedMsg.seq().compareTo(lastDelivered) > 0 && !buf.contains(arrivedMsg)) {
            TreeSet<T> copy = new TreeSet<>(Comparator.comparing(HasSequenceNumber::seq));
            copy.addAll(buf);
            copy.add(arrivedMsg);
            nextBuf = Collections.unmodifiableNavigableSet(copy);
        }
        return new AckedReceiveBuffer<>(lastDelivered, nextCum, nextBuf);
    }

    /**
     * 从缓冲区提取所有连续可投递的消息，并计算缺失空洞的 NACK 列表。
     *
     * @return 提取结果三元组
     */
    public ExtractResult<T> extractDeliverable() {
        List<T> deliver = new ArrayList<>();
        Set<SeqNo> nacks = new HashSet<>();
        SeqNo updatedLastDelivered = lastDelivered;
        SeqNo prev = lastDelivered;

        for (T bufferedMsg : buf) {
            if (bufferedMsg.seq().isSuccessor(updatedLastDelivered)) {
                deliver.add(bufferedMsg);
                updatedLastDelivered = updatedLastDelivered.inc();
            } else if (!bufferedMsg.seq().isSuccessor(prev)) {
                long diff = bufferedMsg.seq().rawValue() - prev.rawValue() - 1L;
                while (diff > 0L) {
                    nacks.add(new SeqNo(prev.rawValue() + diff));
                    diff -= 1L;
                }
            }
            prev = bufferedMsg.seq();
        }

        NavigableSet<T> newBuf;
        if (deliver.isEmpty()) {
            newBuf = buf;
        } else {
            TreeSet<T> filtered = new TreeSet<>(Comparator.comparing(HasSequenceNumber::seq));
            Set<T> deliveredSet = new HashSet<>(deliver);
            for (T item : buf) {
                if (!deliveredSet.contains(item)) {
                    filtered.add(item);
                }
            }
            newBuf = Collections.unmodifiableNavigableSet(filtered);
        }

        AckedReceiveBuffer<T> updated = new AckedReceiveBuffer<>(updatedLastDelivered, cumulativeAck, newBuf);
        return new ExtractResult<>(updated, List.copyOf(deliver), new Ack(cumulativeAck, nacks));
    }

    /**
     * 与另一份接收缓冲区合并（用于同一系统 UID 重连后的状态衔接），过滤所有已投递的旧顺序号消息。
     *
     * @param that 另一份接收缓冲区
     * @return 合并后的接收缓冲区
     */
    public AckedReceiveBuffer<T> mergeFrom(AckedReceiveBuffer<T> that) {
        SeqNo mergedLastDelivered = this.lastDelivered.compareTo(that.lastDelivered) >= 0
                ? this.lastDelivered
                : that.lastDelivered;
        SeqNo mergedCum = this.cumulativeAck.compareTo(that.cumulativeAck) >= 0
                ? this.cumulativeAck
                : that.cumulativeAck;
        TreeSet<T> union = new TreeSet<>(Comparator.comparing(HasSequenceNumber::seq));
        for (T item : this.buf) {
            if (item.seq().compareTo(mergedLastDelivered) > 0) {
                union.add(item);
            }
        }
        for (T item : that.buf) {
            if (item.seq().compareTo(mergedLastDelivered) > 0) {
                union.add(item);
            }
        }
        return new AckedReceiveBuffer<>(mergedLastDelivered, mergedCum, Collections.unmodifiableNavigableSet(union));
    }

    @Override
    public String toString() {
        return buf.stream().map(m -> m.seq().toString()).collect(Collectors.joining(", ", "[", "]"));
    }
}
