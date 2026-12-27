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

import java.io.Serial;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 分布式数据 CRDT 使用的版本向量。
 */
public final class VersionVector implements ReplicatedData, ReplicatedDataSerialization, RemovedNodePruning {
    @Serial
    private static final long serialVersionUID = 1L;

    private static final AtomicLong COUNTER = new AtomicLong(1L);

    /** 版本向量偏序比较结果。 */
    public enum Ordering {
        After, Before, Same, Concurrent
    }

    /** 空版本向量。 */
    public static final VersionVector EMPTY = new VersionVector(Collections.emptySortedMap());

    private final SortedMap<UniqueAddress, Long> versions;

    /**
     * 构造版本向量。
     *
     * @param versions 节点到逻辑计数器的有序映射
     */
    public VersionVector(SortedMap<UniqueAddress, Long> versions) {
        this.versions = Collections.unmodifiableSortedMap(new TreeMap<>(versions));
    }

    /** 返回空版本向量。 */
    public static VersionVector create() {
        return EMPTY;
    }

    /**
     * 创建包含单个节点版本号的 {@link VersionVector}。
     *
     * @param node 节点唯一地址
     * @param version 逻辑时间戳
     * @return 单节点版本向量
     */
    public static VersionVector create(UniqueAddress node, long version) {
        TreeMap<UniqueAddress, Long> map = new TreeMap<>();
        map.put(node, version);
        return new VersionVector(map);
    }

    /**
     * 根据节点版本号映射创建 {@link VersionVector}。
     *
     * @param versions 节点版本号映射
     * @return 版本向量实例
     */
    public static VersionVector create(Map<UniqueAddress, Long> versions) {
        if (versions.isEmpty()) {
            return EMPTY;
        }
        return new VersionVector(new TreeMap<>(versions));
    }

    /** 返回底层只读有序版本映射。 */
    public SortedMap<UniqueAddress, Long> versions() {
        return versions;
    }

    /** 返回版本向量是否为空。 */
    public boolean isEmpty() {
        return versions.isEmpty();
    }

    /** INTERNAL API：返回版本向量条目数。 */
    @InternalApi
    public int size() {
        return versions.size();
    }

    /** INTERNAL API：判断是否包含指定节点的版本记录。 */
    @InternalApi
    public boolean contains(UniqueAddress node) {
        return versions.containsKey(node);
    }

    /** 返回指定节点在版本向量中的时间戳（缺失时返回 {@code 0L}）。 */
    public long versionAt(UniqueAddress node) {
        return versions.getOrDefault(node, 0L);
    }

    /** 为当前节点递增版本号并返回新 {@link VersionVector}。 */
    public VersionVector increment(SelfUniqueAddress node) {
        return increment(node.uniqueAddress());
    }

    /** INTERNAL API：为指定节点递增版本号并返回新 {@link VersionVector}。 */
    @InternalApi
    public VersionVector increment(UniqueAddress node) {
        TreeMap<UniqueAddress, Long> next = new TreeMap<>(versions);
        next.put(node, COUNTER.getAndIncrement());
        return new VersionVector(next);
    }

    /** 将另一个版本向量逐节点取最大时间戳并合并。 */
    public VersionVector merge(VersionVector that) {
        if (that.isEmpty()) {
            return this;
        }
        if (this.isEmpty()) {
            return that;
        }
        TreeMap<UniqueAddress, Long> merged = new TreeMap<>(this.versions);
        for (Map.Entry<UniqueAddress, Long> e : that.versions.entrySet()) {
            UniqueAddress node = e.getKey();
            long v = e.getValue();
            Long current = merged.get(node);
            if (current == null) {
                if (v != 0L) {
                    merged.put(node, v);
                }
            } else if (v > current) {
                merged.put(node, v);
            }
        }
        return new VersionVector(merged);
    }

    @Override
    public VersionVector mergeData(ReplicatedData that) {
        return merge((VersionVector) that);
    }

    /** 比较两个版本向量的因果偏序关系（基于有序键双指针扫描，严格区分缺失键与 0L/负值）。 */
    public Ordering compareTo(VersionVector that) {
        if (this == that) {
            return Ordering.Same;
        }
        java.util.Iterator<Map.Entry<UniqueAddress, Long>> it1 = this.versions.entrySet().iterator();
        java.util.Iterator<Map.Entry<UniqueAddress, Long>> it2 = that.versions.entrySet().iterator();
        Map.Entry<UniqueAddress, Long> e1 = it1.hasNext() ? it1.next() : null;
        Map.Entry<UniqueAddress, Long> e2 = it2.hasNext() ? it2.next() : null;
        Ordering cmp = Ordering.Same;
        while (e1 != null || e2 != null) {
            if (e1 == null) {
                return cmp == Ordering.After ? Ordering.Concurrent : Ordering.Before;
            }
            if (e2 == null) {
                return cmp == Ordering.Before ? Ordering.Concurrent : Ordering.After;
            }
            int keyCmp = e1.getKey().compareTo(e2.getKey());
            if (keyCmp == 0) {
                int valCmp = Long.compare(e1.getValue(), e2.getValue());
                if (valCmp > 0) {
                    if (cmp == Ordering.Before) {
                        return Ordering.Concurrent;
                    }
                    cmp = Ordering.After;
                } else if (valCmp < 0) {
                    if (cmp == Ordering.After) {
                        return Ordering.Concurrent;
                    }
                    cmp = Ordering.Before;
                }
                e1 = it1.hasNext() ? it1.next() : null;
                e2 = it2.hasNext() ? it2.next() : null;
            } else if (keyCmp < 0) {
                if (cmp == Ordering.Before) {
                    return Ordering.Concurrent;
                }
                cmp = Ordering.After;
                e1 = it1.hasNext() ? it1.next() : null;
            } else {
                if (cmp == Ordering.After) {
                    return Ordering.Concurrent;
                }
                cmp = Ordering.Before;
                e2 = it2.hasNext() ? it2.next() : null;
            }
        }
        return cmp;
    }

    @Override
    public Set<UniqueAddress> modifiedByNodes() {
        return Set.copyOf(versions.keySet());
    }

    @Override
    public boolean needPruningFrom(UniqueAddress removedNode) {
        return versions.containsKey(removedNode);
    }

    @Override
    public VersionVector prune(UniqueAddress removedNode, UniqueAddress collapseInto) {
        TreeMap<UniqueAddress, Long> next = new TreeMap<>(versions);
        next.remove(removedNode);
        return new VersionVector(next).increment(collapseInto);
    }

    @Override
    public VersionVector pruningCleanup(UniqueAddress removedNode) {
        if (!versions.containsKey(removedNode)) {
            return this;
        }
        TreeMap<UniqueAddress, Long> next = new TreeMap<>(versions);
        next.remove(removedNode);
        return next.isEmpty() ? EMPTY : new VersionVector(next);
    }

    /** INTERNAL API：返回估算序列化字节数。 */
    @InternalApi
    public int estimatedSize() {
        return versions.size() * (EstimatedSize.UNIQUE_ADDRESS + EstimatedSize.LONG_VALUE);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof VersionVector other && versions.equals(other.versions);
    }

    @Override
    public int hashCode() {
        return versions.hashCode();
    }

    @Override
    public String toString() {
        return "VersionVector(" + versions + ")";
    }
}
