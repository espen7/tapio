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

import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.UniqueAddress;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * INTERNAL API：记录已移除节点在 {@code DataEnvelope} 中的两阶段剪枝状态机。
 */
@InternalApi
public sealed interface PruningState permits PruningState.PruningInitialized, PruningState.PruningPerformed {

    /**
     * 剪枝初始化阶段状态，由负责剪枝的 {@code owner} 收集各存活副本的已见确认。
     *
     * @param owner 负责执行剪枝的节点
     * @param seen 已确认见过该初始化标记的地址集合
     */
    record PruningInitialized(UniqueAddress owner, Set<Address> seen) implements PruningState {
        public PruningInitialized {
            Objects.requireNonNull(owner, "owner");
            seen = Set.copyOf(Objects.requireNonNull(seen, "seen"));
        }

        @Override
        public PruningState addSeen(Address node) {
            if (seen.contains(node) || owner.address().equals(node)) {
                return this;
            }
            Set<Address> nextSeen = new HashSet<>(seen);
            nextSeen.add(node);
            return new PruningInitialized(owner, nextSeen);
        }

        @Override
        public int estimatedSize() {
            return EstimatedSize.UNIQUE_ADDRESS + EstimatedSize.ADDRESS * seen.size();
        }
    }

    /**
     * 剪枝完成阶段状态，作为墓碑标记保留至过期时间点 {@code obsoleteTime}。
     *
     * @param obsoleteTime 标记失效时间戳（毫秒）
     */
    record PruningPerformed(long obsoleteTime) implements PruningState {

        /**
         * 判断当前标记在给定时间下是否已过期可清除。
         *
         * @param currentTime 当前系统毫秒时间戳
         * @return 已到达或超过过期时间则返回 {@code true}
         */
        public boolean isObsolete(long currentTime) {
            return obsoleteTime <= currentTime;
        }

        @Override
        public PruningState addSeen(Address node) {
            return this;
        }

        @Override
        public int estimatedSize() {
            return EstimatedSize.LONG_VALUE;
        }
    }

    /**
     * 单调合并两份剪枝状态。
     *
     * @param that 另一份剪枝状态
     * @return 合并后的剪枝状态
     */
    default PruningState merge(PruningState that) {
        if (this instanceof PruningPerformed p1 && that instanceof PruningPerformed p2) {
            return p1.obsoleteTime() >= p2.obsoleteTime() ? this : that;
        }
        if (this instanceof PruningPerformed) {
            return this;
        }
        if (that instanceof PruningPerformed) {
            return that;
        }
        PruningInitialized init1 = (PruningInitialized) this;
        PruningInitialized init2 = (PruningInitialized) that;
        if (init1.owner().equals(init2.owner())) {
            Set<Address> union = new HashSet<>(init1.seen());
            union.addAll(init2.seen());
            return new PruningInitialized(init1.owner(), union);
        }
        return Member.ADDRESS_ORDERING.compare(init1.owner().address(), init2.owner().address()) > 0 ? that : this;
    }

    /**
     * 记录指定地址已见过当前剪枝状态。
     *
     * @param node 节点地址
     * @return 更新后的剪枝状态
     */
    PruningState addSeen(Address node);

    /**
     * 返回当前剪枝状态的估算序列化大小（字节）。
     *
     * @return 估算字节数
     */
    int estimatedSize();
}
