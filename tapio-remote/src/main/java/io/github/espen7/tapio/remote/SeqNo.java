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

import java.util.Comparator;

/**
 * INTERNAL API：支持 64 位回绕比较语义的系统消息顺序号。
 *
 * @param rawValue 64 位原始序列号值
 */
@InternalApi
public record SeqNo(long rawValue) implements Comparable<SeqNo> {

    /**
     * 对齐 Pekko {@code SeqNo.ord} 的回绕顺序比较器。
     */
    public static final Comparator<SeqNo> ORD = (x, y) -> {
        int sgn = Long.compare(x.rawValue, y.rawValue);
        if (((x.rawValue - y.rawValue) * sgn) < 0L) {
            return -sgn;
        }
        return sgn;
    };

    /**
     * 判断当前顺序号是否为 {@code that} 的直接后继（模 {@code 2^64} 差值为 1）。
     *
     * @param that 前驱顺序号
     * @return 为直接后继时返回 {@code true}
     */
    public boolean isSuccessor(SeqNo that) {
        return (this.rawValue - that.rawValue) == 1L;
    }

    /**
     * 递增顺序号并在到达 64 位上限时自然回绕。
     *
     * @return 递增后的顺序号
     */
    public SeqNo inc() {
        return new SeqNo(this.rawValue + 1L);
    }

    @Override
    public int compareTo(SeqNo that) {
        return ORD.compare(this, that);
    }

    @Override
    public String toString() {
        return String.valueOf(rawValue);
    }
}
