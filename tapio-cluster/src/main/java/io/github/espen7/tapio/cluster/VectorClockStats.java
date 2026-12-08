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

import java.io.Serial;
import java.io.Serializable;

/**
 * INTERNAL API：统计当前 Gossip 向量时钟大小与已确认最新版本成员数量。
 *
 * @param versionSize 向量时钟条目数量
 * @param seenLatest 已见过当前版本的成员数
 */
@InternalApi
public record VectorClockStats(int versionSize, int seenLatest) implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;

    /** 零值统计常量。 */
    public static final VectorClockStats EMPTY = new VectorClockStats(0, 0);
}
