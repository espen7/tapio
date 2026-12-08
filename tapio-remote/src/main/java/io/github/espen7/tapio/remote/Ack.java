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

import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * INTERNAL API：携带累积确认号与选择性否定确认集合的确认对象。
 *
 * @param cumulativeAck 目前已收到的最高顺序号
 * @param nacks 已发现缺失、需要重传的空洞顺序号集合
 */
@InternalApi
public record Ack(SeqNo cumulativeAck, Set<SeqNo> nacks) {

    /**
     * 规范化构造确认对象。
     */
    public Ack {
        Objects.requireNonNull(cumulativeAck, "cumulativeAck");
        nacks = nacks == null ? Set.of() : Set.copyOf(nacks);
    }

    /**
     * 构造不含 NACK 的纯累积确认。
     *
     * @param cumulativeAck 累积确认序号
     */
    public Ack(SeqNo cumulativeAck) {
        this(cumulativeAck, Set.of());
    }

    @Override
    public String toString() {
        String nackStr = nacks.stream().map(SeqNo::toString).collect(Collectors.joining(", ", "{", "}"));
        return "ACK[" + cumulativeAck + ", " + nackStr + "]";
    }
}
