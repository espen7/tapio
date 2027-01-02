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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

/**
 * INTERNAL API：不可变的可达性状态表，记录观察者节点对被观察节点的可达性视图与单调版本号。
 */
@InternalApi
public final class Reachability implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;

    /** 可达性状态枚举。 */
    public enum ReachabilityStatus {
        Reachable, Unreachable, Terminated
    }

    /**
     * 单条可达性记录。
     *
     * @param observer 观察者节点
     * @param subject 被观察节点
     * @param status 可达性状态
     * @param version 观察者递增版本号
     */
    public record Record(
            UniqueAddress observer,
            UniqueAddress subject,
            ReachabilityStatus status,
            long version) implements Serializable {
    }

    /** 空可达性表（全员可达）。 */
    public static final Reachability EMPTY = new Reachability(List.of(), Map.of());

    private final List<Record> records;
    private final Map<UniqueAddress, Long> versions;
    private transient volatile Set<UniqueAddress> cachedAllUnreachable;
    private transient volatile Set<UniqueAddress> cachedAllTerminated;

    /**
     * 构造可达性表。
     *
     * @param records 记录列表
     * @param versions 观察者版本号映射
     */
    public Reachability(List<Record> records, Map<UniqueAddress, Long> versions) {
        this.records = List.copyOf(Objects.requireNonNull(records, "records"));
        this.versions = Map.copyOf(Objects.requireNonNull(versions, "versions"));
    }

    /** 返回所有记录。 */
    public List<Record> records() {
        return records;
    }

    /** 返回观察者版本号映射。 */
    public Map<UniqueAddress, Long> versions() {
        return versions;
    }

    /** 将 {@code subject} 在 {@code observer} 视角下标记为不可达。 */
    public Reachability unreachable(UniqueAddress observer, UniqueAddress subject) {
        return change(observer, subject, ReachabilityStatus.Unreachable);
    }

    /** 将 {@code subject} 在 {@code observer} 视角下标记为可达。 */
    public Reachability reachable(UniqueAddress observer, UniqueAddress subject) {
        return change(observer, subject, ReachabilityStatus.Reachable);
    }

    /** 将 {@code subject} 在 {@code observer} 视角下标记为已终止。 */
    public Reachability terminated(UniqueAddress observer, UniqueAddress subject) {
        return change(observer, subject, ReachabilityStatus.Terminated);
    }

    private Reachability change(UniqueAddress observer, UniqueAddress subject, ReachabilityStatus status) {
        Record existing = null;
        for (Record r : records) {
            if (r.observer().equals(observer) && r.subject().equals(subject)) {
                existing = r;
                break;
            }
        }
        if (existing == null && status == ReachabilityStatus.Reachable) {
            return this;
        }
        if (existing != null && (existing.status() == ReachabilityStatus.Terminated || existing.status() == status)) {
            return this;
        }
        long nextVersion = versions.getOrDefault(observer, 0L) + 1L;
        Map<UniqueAddress, Long> nextVersions = new HashMap<>(versions);
        nextVersions.put(observer, nextVersion);

        List<Record> nextRecords = new ArrayList<>();
        boolean found = false;
        for (Record r : records) {
            if (r.observer().equals(observer) && r.subject().equals(subject)) {
                found = true;
                if (status != ReachabilityStatus.Reachable) {
                    nextRecords.add(new Record(observer, subject, status, nextVersion));
                }
            } else {
                nextRecords.add(r);
            }
        }
        if (!found && status != ReachabilityStatus.Reachable) {
            nextRecords.add(new Record(observer, subject, status, nextVersion));
        }
        return new Reachability(nextRecords, nextVersions);
    }

    private static int statusRank(ReachabilityStatus status) {
        return switch (status) {
            case Reachable -> 0;
            case Unreachable -> 1;
            case Terminated -> 2;
        };
    }

    private static Record mergeRecords(Record r1, Record r2) {
        if (r1.version() > r2.version()) {
            return r1;
        }
        if (r2.version() > r1.version()) {
            return r2;
        }
        return statusRank(r1.status()) >= statusRank(r2.status()) ? r1 : r2;
    }

    private static List<Record> pruneAllReachable(List<Record> recs) {
        if (recs.isEmpty()) {
            return recs;
        }
        Set<UniqueAddress> observersWithNegative = new HashSet<>();
        for (Record r : recs) {
            if (r.status() != ReachabilityStatus.Reachable) {
                observersWithNegative.add(r.observer());
            }
        }
        if (observersWithNegative.isEmpty()) {
            return List.of();
        }
        List<Record> filtered = new ArrayList<>();
        for (Record r : recs) {
            if (observersWithNegative.contains(r.observer())) {
                filtered.add(r);
            }
        }
        return filtered;
    }

    /**
     * 按观察者版本号合并两份可达性表。
     *
     * @param allowed 允许保留的成员集合
     * @param other 另一份可达性表
     * @return 合并后的可达性表
     */
    public Reachability merge(Set<UniqueAddress> allowed, Reachability other) {
        Map<UniqueAddress, Long> mergedVersions = new HashMap<>();
        Set<UniqueAddress> allObservers = new HashSet<>(this.versions.keySet());
        allObservers.addAll(other.versions.keySet());
        allObservers.retainAll(allowed);

        List<Record> mergedRecords = new ArrayList<>();
        for (UniqueAddress obs : allObservers) {
            long v1 = this.versions.getOrDefault(obs, 0L);
            long v2 = other.versions.getOrDefault(obs, 0L);
            Map<UniqueAddress, Record> rows1 = observerRows(obs);
            Map<UniqueAddress, Record> rows2 = other.observerRows(obs);

            List<Record> obsRecords = new ArrayList<>();
            if (rows1 != null && rows2 != null) {
                if (v1 > v2) {
                    for (Record r : rows1.values()) {
                        if (allowed.contains(r.subject())) {
                            obsRecords.add(r);
                        }
                    }
                } else if (v2 > v1) {
                    for (Record r : rows2.values()) {
                        if (allowed.contains(r.subject())) {
                            obsRecords.add(r);
                        }
                    }
                } else {
                    for (Map.Entry<UniqueAddress, Record> e : rows1.entrySet()) {
                        if (allowed.contains(e.getKey())) {
                            Record r2 = rows2.get(e.getKey());
                            obsRecords.add(r2 != null ? mergeRecords(e.getValue(), r2) : e.getValue());
                        }
                    }
                    for (Map.Entry<UniqueAddress, Record> e : rows2.entrySet()) {
                        if (allowed.contains(e.getKey()) && !rows1.containsKey(e.getKey())) {
                            obsRecords.add(e.getValue());
                        }
                    }
                }
            } else if (rows1 != null && v1 >= v2) {
                for (Record r : rows1.values()) {
                    if (allowed.contains(r.subject())) {
                        obsRecords.add(r);
                    }
                }
            } else if (rows2 != null && v2 >= v1) {
                for (Record r : rows2.values()) {
                    if (allowed.contains(r.subject())) {
                        obsRecords.add(r);
                    }
                }
            }

            boolean hasNegative = obsRecords.stream().anyMatch(r -> r.status() != ReachabilityStatus.Reachable);
            if (hasNegative) {
                mergedRecords.addAll(obsRecords);
            }
            long winVer = Math.max(v1, v2);
            if (winVer > 0) {
                mergedVersions.put(obs, winVer);
            }
        }
        return new Reachability(mergedRecords, mergedVersions);
    }

    private Map<UniqueAddress, Record> observerRows(UniqueAddress observer) {
        Map<UniqueAddress, Record> rows = null;
        for (Record r : records) {
            if (r.observer().equals(observer)) {
                if (rows == null) {
                    rows = new HashMap<>();
                }
                rows.put(r.subject(), r);
            }
        }
        return rows;
    }

    /**
     * 移除已退出成员的所有观察与被观察记录。
     *
     * @param nodes 要移除的节点集合
     * @return 清理后的可达性表
     */
    public Reachability remove(Set<UniqueAddress> nodes) {
        if (records.isEmpty() && versions.isEmpty()) {
            return this;
        }
        List<Record> nextRecords = pruneAllReachable(records.stream()
                .filter(r -> !nodes.contains(r.observer()) && !nodes.contains(r.subject()))
                .toList());
        Map<UniqueAddress, Long> nextVersions = new HashMap<>(versions);
        nodes.forEach(nextVersions::remove);
        return new Reachability(nextRecords, nextVersions);
    }

    /** 返回所有被任一观察者判定为不可达（且未终止）的节点集合。 */
    public Set<UniqueAddress> allUnreachable() {
        ensureCache();
        return cachedAllUnreachable;
    }

    /** 返回所有被任一观察者判定为已终止的节点集合。 */
    public Set<UniqueAddress> allTerminated() {
        ensureCache();
        return cachedAllTerminated;
    }

    /** 返回不可达或已终止的节点并集。 */
    public Set<UniqueAddress> allUnreachableOrTerminated() {
        ensureCache();
        if (cachedAllTerminated.isEmpty()) {
            return cachedAllUnreachable;
        }
        Set<UniqueAddress> union = new HashSet<>(cachedAllUnreachable);
        union.addAll(cachedAllTerminated);
        return Collections.unmodifiableSet(union);
    }

    /** 判断指定节点当前是否被所有观察者视为可达。 */
    public boolean isReachable(UniqueAddress node) {
        return !allUnreachableOrTerminated().contains(node);
    }

    /** 判断从 {@code observer} 视角看 {@code subject} 是否可达。 */
    public boolean isReachable(UniqueAddress observer, UniqueAddress subject) {
        return status(observer, subject) == ReachabilityStatus.Reachable;
    }

    /** 返回从 {@code observer} 视角观测到的 {@code subject} 状态（无记录时为 {@link ReachabilityStatus#Reachable}）。 */
    public ReachabilityStatus status(UniqueAddress observer, UniqueAddress subject) {
        for (Record r : records) {
            if (r.observer().equals(observer) && r.subject().equals(subject)) {
                return r.status();
            }
        }
        return ReachabilityStatus.Reachable;
    }

    /** 返回是否全员可达（无任何不可达或已终止记录）。 */
    public boolean isAllReachable() {
        return records.isEmpty() || allUnreachableOrTerminated().isEmpty();
    }

    /** 返回指定观察者标记为不可达（不含 Terminated）的节点集合。 */
    public Set<UniqueAddress> allUnreachableFrom(UniqueAddress observer) {
        Set<UniqueAddress> set = new HashSet<>();
        for (Record r : records) {
            if (r.observer().equals(observer) && r.status() == ReachabilityStatus.Unreachable) {
                set.add(r.subject());
            }
        }
        return Collections.unmodifiableSet(set);
    }

    /** 移除给定观察者集合的全部观察记录与版本号。 */
    public Reachability removeObservers(Set<UniqueAddress> observers) {
        if (observers.isEmpty() || (records.isEmpty() && versions.isEmpty())) {
            return this;
        }
        List<Record> nextRecords = pruneAllReachable(records.stream()
                .filter(r -> !observers.contains(r.observer()))
                .toList());
        Map<UniqueAddress, Long> nextVersions = new HashMap<>(versions);
        observers.forEach(nextVersions::remove);
        return new Reachability(nextRecords, nextVersions);
    }

    /** 按谓词过滤可达性记录并保留有效观察者版本号。 */
    public Reachability filterRecords(Predicate<Record> pred) {
        if (records.isEmpty()) {
            return this;
        }
        List<Record> nextRecords = pruneAllReachable(records.stream().filter(pred).toList());
        return new Reachability(nextRecords, versions);
    }

    /** 返回所有作为观察者出现的节点集合。 */
    public Set<UniqueAddress> allObservers() {
        Set<UniqueAddress> set = new HashSet<>();
        for (Record r : records) {
            set.add(r.observer());
        }
        return Collections.unmodifiableSet(set);
    }

    private void ensureCache() {
        if (cachedAllUnreachable != null) {
            return;
        }
        Set<UniqueAddress> term = new HashSet<>();
        Set<UniqueAddress> unreach = new HashSet<>();
        for (Record r : records) {
            if (r.status() == ReachabilityStatus.Terminated) {
                term.add(r.subject());
            } else if (r.status() == ReachabilityStatus.Unreachable) {
                unreach.add(r.subject());
            }
        }
        unreach.removeAll(term);
        cachedAllTerminated = Collections.unmodifiableSet(term);
        cachedAllUnreachable = Collections.unmodifiableSet(unreach);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof Reachability other
                && versions.equals(other.versions)
                && new HashSet<>(records).equals(new HashSet<>(other.records));
    }

    @Override
    public int hashCode() {
        return Objects.hash(new HashSet<>(records), versions);
    }
}
