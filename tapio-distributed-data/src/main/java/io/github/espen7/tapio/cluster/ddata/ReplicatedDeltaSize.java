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

/**
 * 为 {@link ReplicatedDelta} 提供逻辑大小估算，超过阈值时将被丢弃并回退为全量同步。
 */
public interface ReplicatedDeltaSize {

    /**
     * 返回当前增量的逻辑大小提示值（例如操作数或元素数，而非字节数）。
     *
     * @return 增量逻辑大小
     */
    int deltaSize();
}
