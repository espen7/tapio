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

import io.github.espen7.tapio.annotation.DoNotInherit;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.UniqueAddress;

import java.io.Serial;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * 观察-移除集合（Observed-Remove Set）CRDT，支持在分布式并发场景下安全添加与移除元素（添加优先语义），
 * 并支持 Delta-CRDT 增量传播与已移除节点历史元数据剪枝。
 *
 * @param <A> 集合元素类型
 */
public final class ORSet<A> implements DeltaReplicatedData, ReplicatedDataSerialization, RemovedNodePruning {
    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * {@link ORSet} 增量操作公共标记基接口（不支持外部继承）。
     */
    @DoNotInherit
    public sealed interface DeltaOp
            extends ReplicatedDelta, RequiresCausalDeliveryOfDeltas, ReplicatedDataSerialization
            permits AddDeltaOp, RemoveDeltaOp, FullStateDeltaOp, DeltaGroup {

        @Override
        DeltaOp mergeData(ReplicatedData that);

        @Override
        default DeltaReplicatedData zero() {
            return ORSet.create();
        }
    }

    /** INTERNAL API：单次/合并元素添加增量操作。 */
    @InternalApi
    public static final class AddDeltaOp<A> implements DeltaOp, ReplicatedDeltaSize {
        @Serial
        private static final long serialVersionUID = 1L;
        private final ORSet<A> underlying;

        public AddDeltaOp(ORSet<A> underlying) {
            this.underlying = Objects.requireNonNull(underlying, "underlying");
        }

        public ORSet<A> underlying() {
            return underlying;
        }

        @Override
        public int deltaSize() {
            return 1;
        }

        @Override
        @SuppressWarnings("unchecked")
        public DeltaOp mergeData(ReplicatedData that) {
            if (that instanceof AddDeltaOp<?> other) {
                AddDeltaOp<A> typed = (AddDeltaOp<A>) other;
                Map<A, VersionVector> nextMap = new HashMap<>(underlying.elementsMap);
                nextMap.putAll(typed.underlying.elementsMap);
                return new AddDeltaOp<>(new ORSet<>(nextMap, underlying.vvector.merge(typed.underlying.vvector), null));
            }
            if (that instanceof DeltaGroup<?> group) {
                List<DeltaOp> nextOps = new ArrayList<>(group.ops().size() + 1);
                nextOps.add(this);
                nextOps.addAll(group.ops());
                return new DeltaGroup<>(nextOps);
            }
            return new DeltaGroup<>(List.of(this, (DeltaOp) that));
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof AddDeltaOp<?> other && underlying.equals(other.underlying);
        }

        @Override
        public int hashCode() {
            return Objects.hash(AddDeltaOp.class, underlying);
        }
    }

    /** INTERNAL API：单元素移除增量操作。 */
    @InternalApi
    public static final class RemoveDeltaOp<A> implements DeltaOp, ReplicatedDeltaSize {
        @Serial
        private static final long serialVersionUID = 1L;
        private final ORSet<A> underlying;

        public RemoveDeltaOp(ORSet<A> underlying) {
            this.underlying = Objects.requireNonNull(underlying, "underlying");
            if (underlying.size() != 1) {
                throw new IllegalArgumentException(
                        "RemoveDeltaOp should contain one removed element, but was " + underlying);
            }
        }

        public ORSet<A> underlying() {
            return underlying;
        }

        @Override
        public int deltaSize() {
            return 1;
        }

        @Override
        public DeltaOp mergeData(ReplicatedData that) {
            if (that instanceof DeltaGroup<?> group) {
                List<DeltaOp> nextOps = new ArrayList<>(group.ops().size() + 1);
                nextOps.add(this);
                nextOps.addAll(group.ops());
                return new DeltaGroup<>(nextOps);
            }
            return new DeltaGroup<>(List.of(this, (DeltaOp) that));
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof RemoveDeltaOp<?> other && underlying.equals(other.underlying);
        }

        @Override
        public int hashCode() {
            return Objects.hash(RemoveDeltaOp.class, underlying);
        }
    }

    /** INTERNAL API：全量状态替换增量操作（例如 {@link ORSet#clear}）。 */
    @InternalApi
    public static final class FullStateDeltaOp<A> implements DeltaOp, ReplicatedDeltaSize {
        @Serial
        private static final long serialVersionUID = 1L;
        private final ORSet<A> underlying;

        public FullStateDeltaOp(ORSet<A> underlying) {
            this.underlying = Objects.requireNonNull(underlying, "underlying");
        }

        public ORSet<A> underlying() {
            return underlying;
        }

        @Override
        public int deltaSize() {
            return 1;
        }

        @Override
        public DeltaOp mergeData(ReplicatedData that) {
            if (that instanceof DeltaGroup<?> group) {
                List<DeltaOp> nextOps = new ArrayList<>(group.ops().size() + 1);
                nextOps.add(this);
                nextOps.addAll(group.ops());
                return new DeltaGroup<>(nextOps);
            }
            return new DeltaGroup<>(List.of(this, (DeltaOp) that));
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof FullStateDeltaOp<?> other && underlying.equals(other.underlying);
        }

        @Override
        public int hashCode() {
            return Objects.hash(FullStateDeltaOp.class, underlying);
        }
    }

    /** INTERNAL API：多个按序排列的增量操作组合。 */
    @InternalApi
    public static final class DeltaGroup<A> implements DeltaOp, ReplicatedDeltaSize {
        @Serial
        private static final long serialVersionUID = 1L;
        private final List<DeltaOp> ops;

        public DeltaGroup(List<DeltaOp> ops) {
            this.ops = List.copyOf(Objects.requireNonNull(ops, "ops"));
        }

        public List<DeltaOp> ops() {
            return ops;
        }

        @Override
        public int deltaSize() {
            return ops.size();
        }

        @Override
        public DeltaOp mergeData(ReplicatedData that) {
            if (that instanceof AddDeltaOp<?> thatAdd && !ops.isEmpty()
                    && ops.get(ops.size() - 1) instanceof AddDeltaOp<?> lastAdd) {
                List<DeltaOp> nextOps = new ArrayList<>(ops.size());
                nextOps.addAll(ops.subList(0, ops.size() - 1));
                nextOps.add(lastAdd.mergeData(thatAdd));
                return new DeltaGroup<>(nextOps);
            }
            if (that instanceof DeltaGroup<?> thatGroup) {
                List<DeltaOp> nextOps = new ArrayList<>(ops.size() + thatGroup.ops.size());
                nextOps.addAll(ops);
                nextOps.addAll(thatGroup.ops);
                return new DeltaGroup<>(nextOps);
            }
            List<DeltaOp> nextOps = new ArrayList<>(ops.size() + 1);
            nextOps.addAll(ops);
            nextOps.add((DeltaOp) that);
            return new DeltaGroup<>(nextOps);
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof DeltaGroup<?> other && ops.equals(other.ops);
        }

        @Override
        public int hashCode() {
            return Objects.hash(DeltaGroup.class, ops);
        }
    }

    private final Map<A, VersionVector> elementsMap;
    private final VersionVector vvector;
    private final transient DeltaOp delta;
    private transient ORSet<A> ancestor;

    /**
     * 构造 ORSet。
     *
     * @param elementsMap 元素到其点（dot）版本向量的映射
     * @param vvector 集合全局版本向量
     */
    public ORSet(Map<A, VersionVector> elementsMap, VersionVector vvector) {
        this(elementsMap, vvector, null);
    }

    private ORSet(Map<A, VersionVector> elementsMap, VersionVector vvector, DeltaOp delta) {
        this.elementsMap = Map.copyOf(Objects.requireNonNull(elementsMap, "elementsMap"));
        this.vvector = Objects.requireNonNull(vvector, "vvector");
        this.delta = delta;
    }

    /** 返回空 {@link ORSet}。 */
    public static <A> ORSet<A> create() {
        return new ORSet<>(Map.of(), VersionVector.EMPTY, null);
    }

    /** 返回当前元素不可变集合。 */
    public Set<A> elements() {
        return elementsMap.keySet();
    }

    /** Java API：返回当前元素不可变集合。 */
    public Set<A> getElements() {
        return elementsMap.keySet();
    }

    public boolean contains(A elem) {
        return elementsMap.containsKey(elem);
    }

    public boolean isEmpty() {
        return elementsMap.isEmpty();
    }

    public int size() {
        return elementsMap.size();
    }

    public Map<A, VersionVector> elementsMap() {
        return elementsMap;
    }

    public VersionVector vvector() {
        return vvector;
    }

    @Override
    public Optional<DeltaOp> delta() {
        return Optional.ofNullable(delta);
    }

    @Override
    public ORSet<A> resetDelta() {
        if (delta == null) {
            return this;
        }
        return assignAncestor(new ORSet<>(elementsMap, vvector, null));
    }

    /** 添加元素并返回新的 {@link ORSet}。 */
    public ORSet<A> add(SelfUniqueAddress node, A element) {
        return add(node.uniqueAddress(), element);
    }

    /** INTERNAL API：使用唯一节点地址添加元素。 */
    @InternalApi
    public ORSet<A> add(UniqueAddress node, A element) {
        VersionVector nextVVector = vvector.increment(node);
        VersionVector newDot = VersionVector.create(node, nextVVector.versionAt(node));
        AddDeltaOp<A> addOp = new AddDeltaOp<>(new ORSet<>(Map.of(element, newDot), newDot, null));
        DeltaOp nextDelta = delta == null ? addOp : delta.mergeData(addOp);
        Map<A, VersionVector> nextMap = new HashMap<>(elementsMap);
        nextMap.put(element, newDot);
        return assignAncestor(new ORSet<>(nextMap, nextVVector, nextDelta));
    }

    /** 移除元素并返回新的 {@link ORSet}。 */
    public ORSet<A> remove(SelfUniqueAddress node, A element) {
        return remove(node.uniqueAddress(), element);
    }

    /** INTERNAL API：使用唯一节点地址移除元素。 */
    @InternalApi
    public ORSet<A> remove(UniqueAddress node, A element) {
        VersionVector deltaDot = VersionVector.create(node, vvector.versionAt(node));
        RemoveDeltaOp<A> rmOp = new RemoveDeltaOp<>(new ORSet<>(Map.of(element, deltaDot), vvector, null));
        DeltaOp nextDelta = delta == null ? rmOp : delta.mergeData(rmOp);
        Map<A, VersionVector> nextMap = new HashMap<>(elementsMap);
        nextMap.remove(element);
        return assignAncestor(new ORSet<>(nextMap, vvector, nextDelta));
    }

    /** 清空集合中的所有元素但保留历史版本向量。 */
    public ORSet<A> clear(SelfUniqueAddress node) {
        return clear();
    }

    /** INTERNAL API：清空集合中的所有元素但保留历史版本向量。 */
    @InternalApi
    public ORSet<A> clear() {
        ORSet<A> newFullState = new ORSet<>(Map.of(), vvector, null);
        FullStateDeltaOp<A> clearOp = new FullStateDeltaOp<>(newFullState);
        DeltaOp nextDelta = delta == null ? clearOp : delta.mergeData(clearOp);
        return assignAncestor(new ORSet<>(Map.of(), vvector, nextDelta));
    }

    @Override
    @SuppressWarnings("unchecked")
    public ORSet<A> mergeData(ReplicatedData that) {
        ORSet<A> other = (ORSet<A>) that;
        if (this == other || other.isAncestorOf(this)) {
            return this.clearAncestor();
        }
        if (this.isAncestorOf(other)) {
            return other.clearAncestor();
        }
        return dryMerge(other, false);
    }

    @Override
    @SuppressWarnings("unchecked")
    public ORSet<A> mergeDelta(ReplicatedDelta thatDelta) {
        if (thatDelta instanceof AddDeltaOp<?> addOp) {
            return dryMerge(((AddDeltaOp<A>) addOp).underlying(), true);
        }
        if (thatDelta instanceof RemoveDeltaOp<?> removeOp) {
            return mergeRemoveDelta((RemoveDeltaOp<A>) removeOp);
        }
        if (thatDelta instanceof FullStateDeltaOp<?> fullOp) {
            return dryMerge(((FullStateDeltaOp<A>) fullOp).underlying(), false);
        }
        if (thatDelta instanceof DeltaGroup<?> group) {
            ORSet<A> acc = this;
            for (DeltaOp op : group.ops()) {
                if (op instanceof DeltaGroup<?>) {
                    throw new IllegalArgumentException("ORSet.DeltaGroup should not be nested");
                }
                acc = acc.mergeDelta(op);
            }
            return acc;
        }
        throw new IllegalArgumentException("Unsupported ORSet delta type: " + thatDelta.getClass().getName());
    }

    private ORSet<A> dryMerge(ORSet<A> other, boolean addDeltaOp) {
        Map<A, VersionVector> entries = new HashMap<>();

        ORSet<A> smaller = this.elementsMap.size() < other.elementsMap.size() ? this : other;
        ORSet<A> larger = smaller == this ? other : this;
        for (A key : smaller.elementsMap.keySet()) {
            if (larger.elementsMap.containsKey(key)) {
                VersionVector lhsDots = this.elementsMap.get(key);
                VersionVector rhsDots = other.elementsMap.get(key);
                VersionVector mergedDots = mergeCommonDots(lhsDots, other.vvector, rhsDots, this.vvector);
                if (!mergedDots.isEmpty()) {
                    entries.put(key, mergedDots);
                }
            }
        }

        for (Map.Entry<A, VersionVector> e : this.elementsMap.entrySet()) {
            A key = e.getKey();
            if (!other.elementsMap.containsKey(key)) {
                if (addDeltaOp) {
                    entries.put(key, e.getValue());
                } else {
                    VersionVector dots = e.getValue();
                    VersionVector.Ordering ord = other.vvector.compareTo(dots);
                    if (ord != VersionVector.Ordering.After && ord != VersionVector.Ordering.Same) {
                        VersionVector remaining = subtractDots(dots, other.vvector);
                        if (!remaining.isEmpty()) {
                            entries.put(key, remaining);
                        }
                    }
                }
            }
        }

        for (Map.Entry<A, VersionVector> e : other.elementsMap.entrySet()) {
            A key = e.getKey();
            if (!this.elementsMap.containsKey(key)) {
                VersionVector dots = e.getValue();
                VersionVector.Ordering ord = this.vvector.compareTo(dots);
                if (ord != VersionVector.Ordering.After && ord != VersionVector.Ordering.Same) {
                    VersionVector remaining = subtractDots(dots, this.vvector);
                    if (!remaining.isEmpty()) {
                        entries.put(key, remaining);
                    }
                }
            }
        }

        clearAncestor();
        return new ORSet<>(Collections.unmodifiableMap(entries), this.vvector.merge(other.vvector), null);
    }

    private static VersionVector mergeCommonDots(
            VersionVector lhsDots,
            VersionVector rhsVvector,
            VersionVector rhsDots,
            VersionVector lhsVvector) {
        TreeMap<UniqueAddress, Long> surviving = new TreeMap<>();
        for (Map.Entry<UniqueAddress, Long> e : lhsDots.versions().entrySet()) {
            UniqueAddress n = e.getKey();
            long v = e.getValue();
            if ((rhsDots.contains(n) && rhsDots.versionAt(n) == v) || rhsVvector.versionAt(n) < v) {
                surviving.merge(n, v, Math::max);
            }
        }
        for (Map.Entry<UniqueAddress, Long> e : rhsDots.versions().entrySet()) {
            UniqueAddress n = e.getKey();
            long v = e.getValue();
            if ((lhsDots.contains(n) && lhsDots.versionAt(n) == v) || lhsVvector.versionAt(n) < v) {
                surviving.merge(n, v, Math::max);
            }
        }
        return VersionVector.create(surviving);
    }

    /**
     * INTERNAL API：从 {@code dot} 中剔除已被 {@code vvector} 覆盖的条目。
     */
    @InternalApi
    public static VersionVector subtractDots(VersionVector dot, VersionVector vvector) {
        if (dot.isEmpty()) {
            return VersionVector.EMPTY;
        }
        TreeMap<UniqueAddress, Long> remaining = new TreeMap<>();
        for (Map.Entry<UniqueAddress, Long> e : dot.versions().entrySet()) {
            if (vvector.versionAt(e.getKey()) < e.getValue()) {
                remaining.put(e.getKey(), e.getValue());
            }
        }
        return VersionVector.create(remaining);
    }

    private ORSet<A> mergeRemoveDelta(RemoveDeltaOp<A> thatDelta) {
        ORSet<A> that = thatDelta.underlying();
        Map.Entry<A, VersionVector> head = that.elementsMap.entrySet().iterator().next();
        A elem = head.getKey();
        VersionVector thatDot = head.getValue();
        VersionVector deleteDots = that.vvector;
        VersionVector thisDot = this.elementsMap.get(elem);

        boolean deleteDotsAreGreater = false;
        if (thisDot != null) {
            deleteDotsAreGreater = true;
            for (Map.Entry<UniqueAddress, Long> e : deleteDots.versions().entrySet()) {
                if (thisDot.versionAt(e.getKey()) > e.getValue()) {
                    deleteDotsAreGreater = false;
                    break;
                }
            }
        }

        Map<A, VersionVector> nextElementsMap = this.elementsMap;
        if (deleteDotsAreGreater) {
            boolean allThisDotNodesSeen = true;
            for (UniqueAddress thisDotNode : thisDot.versions().keySet()) {
                if (!deleteDots.contains(thisDotNode)) {
                    allThisDotNodesSeen = false;
                    break;
                }
            }
            if (allThisDotNodesSeen) {
                Map<A, VersionVector> copy = new HashMap<>(elementsMap);
                copy.remove(elem);
                nextElementsMap = copy;
            }
        }
        clearAncestor();
        VersionVector nextVvector = vvector.merge(thatDot);
        return new ORSet<>(nextElementsMap, nextVvector, null);
    }

    private ORSet<A> assignAncestor(ORSet<A> newData) {
        newData.ancestor = this.ancestor == null ? this : this.ancestor;
        this.ancestor = null;
        return newData;
    }

    private boolean isAncestorOf(ORSet<A> that) {
        return that.ancestor == this;
    }

    private ORSet<A> clearAncestor() {
        this.ancestor = null;
        return this;
    }

    @Override
    public Set<UniqueAddress> modifiedByNodes() {
        return vvector.modifiedByNodes();
    }

    @Override
    public boolean needPruningFrom(UniqueAddress removedNode) {
        return vvector.needPruningFrom(removedNode);
    }

    @Override
    public ORSet<A> prune(UniqueAddress removedNode, UniqueAddress collapseInto) {
        Map<A, VersionVector> pruned = new HashMap<>();
        for (Map.Entry<A, VersionVector> entry : elementsMap.entrySet()) {
            if (entry.getValue().needPruningFrom(removedNode)) {
                pruned.put(entry.getKey(), entry.getValue().prune(removedNode, collapseInto));
            }
        }
        if (pruned.isEmpty()) {
            return new ORSet<>(elementsMap, vvector.prune(removedNode, collapseInto), delta);
        }
        Map<A, VersionVector> nextMap = new HashMap<>(elementsMap);
        nextMap.putAll(pruned);
        ORSet<A> newSet = new ORSet<>(nextMap, vvector.prune(removedNode, collapseInto), null);
        for (A elem : pruned.keySet()) {
            newSet = newSet.add(collapseInto, elem);
        }
        return newSet;
    }

    @Override
    public ORSet<A> pruningCleanup(UniqueAddress removedNode) {
        Map<A, VersionVector> updated = new HashMap<>(elementsMap);
        boolean changed = false;
        for (Map.Entry<A, VersionVector> entry : elementsMap.entrySet()) {
            if (entry.getValue().needPruningFrom(removedNode)) {
                VersionVector newDot = entry.getValue().pruningCleanup(removedNode);
                if (newDot.isEmpty()) {
                    updated.remove(entry.getKey());
                } else {
                    updated.put(entry.getKey(), newDot);
                }
                changed = true;
            }
        }
        return new ORSet<>(changed ? updated : elementsMap, vvector.pruningCleanup(removedNode), null);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof ORSet<?> other
                && elementsMap.equals(other.elementsMap)
                && vvector.equals(other.vvector);
    }

    @Override
    public int hashCode() {
        return Objects.hash(elementsMap, vvector);
    }

    @Override
    public String toString() {
        return "ORSet(" + elementsMap.keySet() + ")";
    }
}
