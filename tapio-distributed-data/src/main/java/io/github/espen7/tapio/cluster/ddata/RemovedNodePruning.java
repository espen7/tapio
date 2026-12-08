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

import io.github.espen7.tapio.cluster.UniqueAddress;

import java.util.Set;

/**
 * 支持清理已移除集群节点历史元数据的 {@link ReplicatedData} 扩展接口。
 */
public interface RemovedNodePruning extends ReplicatedData {

    /**
     * 返回曾修改过此数据状态、节点离开后可能需要剪枝清理的节点集合。
     *
     * @return 修改节点集合
     */
    Set<UniqueAddress> modifiedByNodes();

    /**
     * 判断当前数据是否仍包含来自指定已移除节点的状态。
     *
     * @param removedNode 已从集群移除的节点
     * @return 若存在待清理状态则返回 {@code true}
     */
    boolean needPruningFrom(UniqueAddress removedNode);

    /**
     * 将已移除节点的状态折叠迁移到存活节点 {@code collapseInto} 上。
     *
     * @param removedNode 已从集群移除的节点
     * @param collapseInto 接管状态的存活节点
     * @return 剪枝后的新状态
     */
    ReplicatedData prune(UniqueAddress removedNode, UniqueAddress collapseInto);

    /**
     * 清理已完成剪枝的已移除节点残余条目，防止后续合并时重新带回。
     *
     * @param removedNode 已从集群移除并完成剪枝的节点
     * @return 清理后的新状态
     */
    ReplicatedData pruningCleanup(UniqueAddress removedNode);
}
