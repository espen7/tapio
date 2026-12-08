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

import java.util.Optional;

/**
 * 支持 Delta-CRDT 增量复制的 {@link ReplicatedData} 扩展接口。
 */
public interface DeltaReplicatedData extends ReplicatedData {

    /**
     * 返回自上次 {@link #resetDelta()} 以来累积的增量状态。
     *
     * @return 若存在增量则返回对应的 {@link ReplicatedDelta}
     */
    Optional<? extends ReplicatedDelta> delta();

    /**
     * 将远端传来的增量状态合并到当前完整状态中。
     *
     * @param thatDelta 增量对象
     * @return 合并后的完整 {@link ReplicatedData}
     */
    ReplicatedData mergeDelta(ReplicatedDelta thatDelta);

    /**
     * 重置并返回不包含累积增量的干净数据副本。
     *
     * @return 清除增量后的实例
     */
    ReplicatedData resetDelta();
}
