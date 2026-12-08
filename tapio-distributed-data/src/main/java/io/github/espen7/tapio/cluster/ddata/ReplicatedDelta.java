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
 * {@link DeltaReplicatedData} 生成的增量状态标记接口。
 */
public interface ReplicatedDelta extends ReplicatedData {

    /**
     * 返回对应的空完整状态，用于接收端不存在已有状态时作为合并起点。
     *
     * @return 空的 {@link DeltaReplicatedData} 实例
     */
    DeltaReplicatedData zero();
}
