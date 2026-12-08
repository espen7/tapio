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
 * INTERNAL API：统计节点接收 Gossip 的类型分布计数。
 *
 * @param receivedGossipCount 接收 Gossip 总次数
 * @param mergeCount 发生并发合并次数
 * @param sameCount 同版本（仅合并 seen）次数
 * @param newerCount 收到更新版本次数
 * @param olderCount 收到更旧版本次数
 */
@InternalApi
public record GossipStats(
        long receivedGossipCount,
        long mergeCount,
        long sameCount,
        long newerCount,
        long olderCount) implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;

    /** 零值统计常量。 */
    public static final GossipStats EMPTY = new GossipStats(0L, 0L, 0L, 0L, 0L);

    public GossipStats incrementMergeCount() {
        return new GossipStats(receivedGossipCount + 1L, mergeCount + 1L, sameCount, newerCount, olderCount);
    }

    public GossipStats incrementSameCount() {
        return new GossipStats(receivedGossipCount + 1L, mergeCount, sameCount + 1L, newerCount, olderCount);
    }

    public GossipStats incrementNewerCount() {
        return new GossipStats(receivedGossipCount + 1L, mergeCount, sameCount, newerCount + 1L, olderCount);
    }

    public GossipStats incrementOlderCount() {
        return new GossipStats(receivedGossipCount + 1L, mergeCount, sameCount, newerCount, olderCount + 1L);
    }

    public GossipStats plus(GossipStats that) {
        return new GossipStats(
                receivedGossipCount + that.receivedGossipCount,
                mergeCount + that.mergeCount,
                sameCount + that.sameCount,
                newerCount + that.newerCount,
                olderCount + that.olderCount);
    }

    public GossipStats minus(GossipStats that) {
        return new GossipStats(
                receivedGossipCount - that.receivedGossipCount,
                mergeCount - that.mergeCount,
                sameCount - that.sameCount,
                newerCount - that.newerCount,
                olderCount - that.olderCount);
    }
}
