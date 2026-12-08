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
import io.github.espen7.tapio.cluster.UniqueAddress;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * INTERNAL API：由 {@link Replicator} 使用的增量传播选择器，负责缓存各键增量并按轮询分片推送至集群节点。
 */
@InternalApi
public abstract class DeltaPropagationSelector {

    /**
     * 单个键在某次增量传播中的合并条目与序列号区间。
     *
     * @param delta 合并后的增量对象（或占位符）
     * @param fromSeqNr 起始序列号
     * @param toSeqNr 结束序列号
     */
    @InternalApi
    public record DeltaEntry(ReplicatedData delta, long fromSeqNr, long toSeqNr) {
    }

    private record CacheKey(String key, long fromSeqNr, long toSeqNr) {
    }

    private long propagationCount = 0L;
    private final Map<String, Long> deltaCounter = new HashMap<>();
    private final Map<String, TreeMap<Long, ReplicatedData>> deltaEntries = new HashMap<>();
    private final Map<String, Map<UniqueAddress, Long>> deltaSentToNode = new HashMap<>();
    private long deltaNodeRoundRobinCounter = 0L;

    /** 返回累计触发 {@link #collectPropagations()} 的次数。 */
    public long propagationCount() {
        return propagationCount;
    }

    /** 返回单个 gossip 周期内拆分增量传播的除数。 */
    public abstract int gossipIntervalDivisor();

    /** 返回当前可接收增量传播的目标节点有序列表。 */
    public abstract List<UniqueAddress> allNodes();

    /** 将收集到的多键增量条目打包为 {@link Replicator.Internal.DeltaPropagation} 消息。 */
    public abstract Replicator.Internal.DeltaPropagation createDeltaPropagation(Map<String, DeltaEntry> deltas);

    /** 返回允许携带的增量逻辑尺寸上限。 */
    public abstract int maxDeltaSize();

    /**
     * 返回给定键当前的本地增量序列号。
     *
     * @param key 数据键 ID
     * @return 当前序列号，不存在时返回 {@code 0}
     */
    public long currentVersion(String key) {
        return deltaCounter.getOrDefault(key, 0L);
    }

    /**
     * 为指定键追加一次新的增量记录并递增序列号。
     *
     * @param key 数据键 ID
     * @param delta 增量对象
     */
    public void update(String key, ReplicatedData delta) {
        long version = deltaCounter.getOrDefault(key, 0L) + 1L;
        deltaCounter.put(key, version);
        TreeMap<Long, ReplicatedData> entriesForKey =
                deltaEntries.computeIfAbsent(key, ignored -> new TreeMap<>());
        entriesForKey.put(version, delta);
    }

    /**
     * 删除指定键的所有增量缓存与发送游标。
     *
     * @param key 数据键 ID
     */
    public void delete(String key) {
        deltaEntries.remove(key);
        deltaCounter.remove(key);
        deltaSentToNode.remove(key);
    }

    /**
     * 计算单次增量 tick 应选取的目标节点切片数量（2 至 10 个，且不超过节点总数）。
     *
     * @param allNodesSize 可用节点总数
     * @return 本轮发送节点数
     */
    public int nodesSliceSize(int allNodesSize) {
        return Math.min(Math.max((allNodesSize / gossipIntervalDivisor()) + 1, 2), Math.min(allNodesSize, 10));
    }

    /**
     * 收集本轮应向部分节点发送的 {@link Replicator.Internal.DeltaPropagation} 消息映射。
     *
     * @return 目标节点到增量传播消息的映射
     */
    public Map<UniqueAddress, Replicator.Internal.DeltaPropagation> collectPropagations() {
        propagationCount += 1L;
        List<UniqueAddress> all = allNodes();
        if (all.isEmpty()) {
            return Map.of();
        }
        int sliceSize = nodesSliceSize(all.size());
        List<UniqueAddress> slice;
        if (all.size() <= sliceSize) {
            slice = all;
        } else {
            int idx = (int) (deltaNodeRoundRobinCounter % all.size());
            slice = new ArrayList<>(sliceSize);
            int firstEnd = Math.min(idx + sliceSize, all.size());
            for (int k = idx; k < firstEnd; k++) {
                slice.add(all.get(k));
            }
            for (int k = 0; slice.size() < sliceSize; k++) {
                slice.add(all.get(k));
            }
        }
        deltaNodeRoundRobinCounter += sliceSize;

        Map<UniqueAddress, Replicator.Internal.DeltaPropagation> result = new HashMap<>();
        Map<CacheKey, ReplicatedData> cache = new HashMap<>();

        for (UniqueAddress node : slice) {
            Map<String, DeltaEntry> deltas = new HashMap<>();
            for (Map.Entry<String, TreeMap<Long, ReplicatedData>> entry : deltaEntries.entrySet()) {
                String key = entry.getKey();
                TreeMap<Long, ReplicatedData> entries = entry.getValue();
                Map<UniqueAddress, Long> sentForKey =
                        deltaSentToNode.computeIfAbsent(key, ignored -> new TreeMap<>());
                long sentVersion = sentForKey.getOrDefault(node, 0L);
                NavigableMap<Long, ReplicatedData> afterSent = deltaEntriesAfter(entries, sentVersion);
                if (!afterSent.isEmpty()) {
                    long fromSeqNr = afterSent.firstKey();
                    long toSeqNr = afterSent.lastKey();
                    CacheKey cacheKey = new CacheKey(key, fromSeqNr, toSeqNr);
                    ReplicatedData deltaGroup = cache.get(cacheKey);
                    if (deltaGroup == null) {
                        deltaGroup = reduceDeltaEntries(afterSent);
                        cache.put(cacheKey, deltaGroup);
                    }
                    deltas.put(key, new DeltaEntry(deltaGroup, fromSeqNr, toSeqNr));
                    sentForKey.put(node, toSeqNr);
                }
            }
            if (!deltas.isEmpty()) {
                result.put(node, createDeltaPropagation(deltas));
            }
        }
        return result;
    }

    private ReplicatedData reduceDeltaEntries(NavigableMap<Long, ReplicatedData> entries) {
        ReplicatedData acc = null;
        for (ReplicatedData d2 : entries.values()) {
            if (acc == null) {
                acc = d2;
            } else {
                ReplicatedData merged;
                if (d2 == Replicator.Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER) {
                    merged = Replicator.Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER;
                } else {
                    merged = acc.mergeData(d2);
                }
                if (merged instanceof ReplicatedDeltaSize size && size.deltaSize() >= maxDeltaSize()) {
                    acc = Replicator.Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER;
                } else {
                    acc = merged;
                }
            }
        }
        return acc;
    }

    private static NavigableMap<Long, ReplicatedData> deltaEntriesAfter(
            TreeMap<Long, ReplicatedData> entries, long version) {
        if (entries.isEmpty()) {
            return Collections.emptyNavigableMap();
        }
        return entries.tailMap(version, false);
    }

    /**
     * 判断指定键是否仍存在未清理的增量记录。
     *
     * @param key 数据键 ID
     * @return 若存在增量条目则返回 {@code true}
     */
    public boolean hasDeltaEntries(String key) {
        TreeMap<Long, ReplicatedData> map = deltaEntries.get(key);
        return map != null && !map.isEmpty();
    }

    private long findSmallestVersionPropagatedToAllNodes(String key, List<UniqueAddress> all) {
        Map<UniqueAddress, Long> sentForKey = deltaSentToNode.get(key);
        if (sentForKey == null || sentForKey.isEmpty()) {
            return 0L;
        }
        for (UniqueAddress node : all) {
            if (!sentForKey.containsKey(node)) {
                return 0L;
            }
        }
        long min = Long.MAX_VALUE;
        for (Long v : sentForKey.values()) {
            if (v < min) {
                min = v;
            }
        }
        return min == Long.MAX_VALUE ? 0L : min;
    }

    /**
     * 清理所有已确认传播到全部目标节点的历史增量条目。
     */
    public void cleanupDeltaEntries() {
        List<UniqueAddress> all = allNodes();
        if (all.isEmpty()) {
            deltaEntries.clear();
        } else {
            for (Map.Entry<String, TreeMap<Long, ReplicatedData>> entry : deltaEntries.entrySet()) {
                long minVersion = findSmallestVersionPropagatedToAllNodes(entry.getKey(), all);
                if (minVersion > 0L) {
                    TreeMap<Long, ReplicatedData> trimmed =
                            new TreeMap<>(deltaEntriesAfter(entry.getValue(), minVersion));
                    entry.setValue(trimmed);
                }
            }
        }
    }

    /**
     * 在节点移除后清理该节点的已发送游标记录。
     *
     * @param address 已移除的节点唯一地址
     */
    public void cleanupRemovedNode(UniqueAddress address) {
        for (Map<UniqueAddress, Long> sentForKey : deltaSentToNode.values()) {
            sentForKey.remove(address);
        }
    }
}
