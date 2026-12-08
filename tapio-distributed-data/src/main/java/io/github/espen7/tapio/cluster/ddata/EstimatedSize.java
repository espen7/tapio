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
package io.github.espen7.tapio.cluster.ddata;

import io.github.espen7.tapio.annotation.InternalApi;

/**
 * INTERNAL API：构造 Gossip 消息分片时用于估算常见序列化元素字节数的常量集合。
 */
@InternalApi
public final class EstimatedSize {
    /** {@code long} 数值估算字节数。 */
    public static final int LONG_VALUE = 8;

    /** {@code Address} 估算字节数。 */
    public static final int ADDRESS = 50;

    /** {@code UniqueAddress} 估算字节数。 */
    public static final int UNIQUE_ADDRESS = ADDRESS + LONG_VALUE;

    private EstimatedSize() {
    }
}
