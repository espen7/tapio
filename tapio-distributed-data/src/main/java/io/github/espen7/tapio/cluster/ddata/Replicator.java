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

import com.google.protobuf.ByteString;
import com.typesafe.config.Config;
import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.DoNotInherit;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.MemberStatus;
import io.github.espen7.tapio.cluster.UniqueAddress;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.japi.pf.PartialFunction;
import io.github.espen7.tapio.serialization.SerializationExtension;
import io.github.espen7.tapio.serialization.Serializer;
import io.github.espen7.tapio.util.NoStackTrace;

import java.io.NotSerializableException;
import java.io.Serial;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

/**
 * 分布式 CRDT 复制器 Actor，提供 {@link Update}、{@link Get}、{@link Subscribe}、{@link Delete}
 * 以及基于 Delta-CRDT、两阶段 Gossip 摘要（{@link Internal.Status}/{@link Internal.Gossip}）与
 * 已移除节点剪枝（{@link RemovedNodePruning}）的最终一致性复制。
 */
public final class Replicator extends AbstractLoggingActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    /** 多数派默认最小下限。 */
    public static final int DefaultMajorityMinCap = 0;

    /** Java API：返回 {@link ReadLocal} 单例。 */
    public static ReadLocal readLocal() {
        return ReadLocal.INSTANCE;
    }

    /** Java API：返回 {@link WriteLocal} 单例。 */
    public static WriteLocal writeLocal() {
        return WriteLocal.INSTANCE;
    }

    /** Java API：返回 {@link GetReplicaCount} 单例。 */
    public static GetReplicaCount getReplicaCount() {
        return GetReplicaCount.INSTANCE;
    }

    /** Java API：返回 {@link FlushChanges} 单例。 */
    public static FlushChanges flushChanges() {
        return FlushChanges.INSTANCE;
    }

    /** 写一致性级别。 */
    @DoNotInherit
    public sealed interface WriteConsistency
            permits WriteLocal, WriteTo, WriteMajority, WriteMajorityPlus, WriteAll {
        Duration timeout();
    }

    /** 仅写入本地副本即返回成功。 */
    public static final class WriteLocal implements WriteConsistency {
        public static final WriteLocal INSTANCE = new WriteLocal();

        private WriteLocal() {
        }

        @Override
        public Duration timeout() {
            return Duration.ZERO;
        }
    }

    /** 至少写入 {@code n} 个节点。 */
    public record WriteTo(int n, Duration timeout) implements WriteConsistency {
        public WriteTo {
            if (n < 2) {
                throw new IllegalArgumentException("WriteTo n must be >= 2, use WriteLocal for n=1");
            }
        }
    }

    /** 至少写入多数派节点。 */
    public record WriteMajority(Duration timeout, int minCap) implements WriteConsistency {
        public WriteMajority(Duration timeout) {
            this(timeout, DefaultMajorityMinCap);
        }
    }

    /** 至少写入多数派加额外指定数量节点（自动排除 Exiting 节点）。 */
    public record WriteMajorityPlus(Duration timeout, int additional, int minCap) implements WriteConsistency {
        public WriteMajorityPlus(Duration timeout, int additional) {
            this(timeout, additional, DefaultMajorityMinCap);
        }
    }

    /** 写入全部活跃副本节点（自动排除 Exiting 节点）。 */
    public record WriteAll(Duration timeout) implements WriteConsistency {
    }

    /** 读一致性级别。 */
    @DoNotInherit
    public sealed interface ReadConsistency
            permits ReadLocal, ReadFrom, ReadMajority, ReadMajorityPlus, ReadAll {
        Duration timeout();
    }

    /** 仅读取本地副本。 */
    public static final class ReadLocal implements ReadConsistency {
        public static final ReadLocal INSTANCE = new ReadLocal();

        private ReadLocal() {
        }

        @Override
        public Duration timeout() {
            return Duration.ZERO;
        }
    }

    /** 从至少 {@code n} 个节点读取并合并。 */
    public record ReadFrom(int n, Duration timeout) implements ReadConsistency {
        public ReadFrom {
            if (n < 2) {
                throw new IllegalArgumentException("ReadFrom n must be >= 2, use ReadLocal for n=1");
            }
        }
    }

    /** 从多数派节点读取并合并。 */
    public record ReadMajority(Duration timeout, int minCap) implements ReadConsistency {
        public ReadMajority(Duration timeout) {
            this(timeout, DefaultMajorityMinCap);
        }
    }

    /** 从多数派加额外指定数量节点读取并合并（自动排除 Exiting 节点）。 */
    public record ReadMajorityPlus(Duration timeout, int additional, int minCap) implements ReadConsistency {
        public ReadMajorityPlus(Duration timeout, int additional) {
            this(timeout, additional, DefaultMajorityMinCap);
        }
    }

    /** 从全部活跃副本节点读取并合并（自动排除 Exiting 节点）。 */
    public record ReadAll(Duration timeout) implements ReadConsistency {
    }

    /** INTERNAL API：查询当前已存储键集合命令。 */
    @InternalApi
    public static final class GetKeyIds {
        public static final GetKeyIds INSTANCE = new GetKeyIds();

        private GetKeyIds() {
        }
    }

    /** INTERNAL API：{@link GetKeyIds} 命令响应。 */
    @InternalApi
    public record GetKeyIdsResult(Set<String> keyIds) {
        public GetKeyIdsResult {
            keyIds = Set.copyOf(Objects.requireNonNull(keyIds, "keyIds"));
        }

        public Set<String> getKeyIds() {
            return keyIds;
        }
    }

    /** 客户端操作命令公共基接口。 */
    @DoNotInherit
    public sealed interface Command<A extends ReplicatedData> permits Get, Update, Delete {
        Key<A> key();
    }

    /** 读取 CRDT 条目请求。 */
    public record Get<A extends ReplicatedData>(
            Key<A> key, ReadConsistency consistency, Optional<Object> request)
            implements Command<A>, ReplicatorMessage {
        public Get {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(consistency, "consistency");
            request = request == null ? Optional.empty() : request;
        }

        public Get(Key<A> key, ReadConsistency consistency) {
            this(key, consistency, Optional.empty());
        }
    }

    /** 读取响应基接口。 */
    @DoNotInherit
    public sealed interface GetResponse<A extends ReplicatedData>
            extends NoSerializationVerificationNeeded
            permits GetSuccess, NotFound, GetFailure, GetDataDeleted {
        Key<A> key();

        Optional<Object> request();

        default Optional<Object> getRequest() {
            return request();
        }
    }

    /** 读取成功响应。 */
    public record GetSuccess<A extends ReplicatedData>(Key<A> key, Optional<Object> request, A dataValue)
            implements GetResponse<A>, ReplicatorMessage {
        @SuppressWarnings("unchecked")
        public <T extends ReplicatedData> T get(Key<T> k) {
            if (!this.key.equals(k)) {
                throw new IllegalArgumentException("wrong key used, must use contained key");
            }
            return (T) dataValue;
        }
    }

    /** 键不存在响应。 */
    public record NotFound<A extends ReplicatedData>(Key<A> key, Optional<Object> request)
            implements GetResponse<A>, ReplicatorMessage {
    }

    /** 读一致性超时或副本不足失败响应。 */
    public record GetFailure<A extends ReplicatedData>(Key<A> key, Optional<Object> request)
            implements GetResponse<A>, ReplicatorMessage {
    }

    /** 键已被删除时的读取响应。 */
    public record GetDataDeleted<A extends ReplicatedData>(Key<A> key, Optional<Object> request)
            implements GetResponse<A> {
    }

    /** 订阅键变更通知。 */
    public record Subscribe<A extends ReplicatedData>(Key<A> key, ActorRef subscriber)
            implements ReplicatorMessage {
    }

    /** 退订键变更通知。 */
    public record Unsubscribe<A extends ReplicatedData>(Key<A> key, ActorRef subscriber)
            implements ReplicatorMessage {
    }

    /** 订阅推送响应基接口。 */
    @DoNotInherit
    public sealed interface SubscribeResponse<A extends ReplicatedData>
            extends NoSerializationVerificationNeeded
            permits Changed, Deleted, Expired {
        Key<A> key();
    }

    /** 键数据变更通知。 */
    public record Changed<A extends ReplicatedData>(Key<A> key, A dataValue)
            implements SubscribeResponse<A>, ReplicatorMessage {
        @SuppressWarnings("unchecked")
        public <T extends ReplicatedData> T get(Key<T> k) {
            if (!this.key.equals(k)) {
                throw new IllegalArgumentException("wrong key used, must use contained key");
            }
            return (T) dataValue;
        }
    }

    /** 键已被删除通知。 */
    public record Deleted<A extends ReplicatedData>(Key<A> key) implements SubscribeResponse<A> {
    }

    /** 键因非活跃已过期移除通知。 */
    public record Expired<A extends ReplicatedData>(Key<A> key) implements SubscribeResponse<A> {
    }

    /** 更新（或初始化）CRDT 条目请求。 */
    public static final class Update<A extends ReplicatedData>
            implements Command<A>, NoSerializationVerificationNeeded {
        private final Key<A> key;
        private final WriteConsistency consistency;
        private final Optional<Object> request;
        private final Function<Optional<A>, A> modify;

        public Update(Key<A> key, A initial, WriteConsistency consistency, Function<A, A> modify) {
            this(key, initial, consistency, Optional.empty(), modify);
        }

        public Update(
                Key<A> key,
                A initial,
                WriteConsistency consistency,
                Optional<Object> request,
                Function<A, A> modify) {
            this(key, consistency, request, current -> modify.apply(current.orElse(initial)));
        }

        public Update(
                Key<A> key,
                WriteConsistency consistency,
                Optional<Object> request,
                Function<Optional<A>, A> modify) {
            this.key = Objects.requireNonNull(key, "key");
            this.consistency = Objects.requireNonNull(consistency, "consistency");
            this.request = request == null ? Optional.empty() : request;
            this.modify = Objects.requireNonNull(modify, "modify");
        }

        @Override
        public Key<A> key() {
            return key;
        }

        public WriteConsistency consistency() {
            return consistency;
        }

        public Optional<Object> request() {
            return request;
        }

        public Function<Optional<A>, A> modify() {
            return modify;
        }

        @SuppressWarnings("unchecked")
        A applyModify(Optional<ReplicatedData> existing) {
            return modify.apply(existing.map(d -> (A) d));
        }
    }

    /** 更新响应基接口。 */
    @DoNotInherit
    public sealed interface UpdateResponse<A extends ReplicatedData>
            extends NoSerializationVerificationNeeded
            permits UpdateSuccess, UpdateFailure, UpdateDataDeleted {
        Key<A> key();

        Optional<Object> request();
    }

    /** 更新成功响应。 */
    public record UpdateSuccess<A extends ReplicatedData>(Key<A> key, Optional<Object> request)
            implements UpdateResponse<A>, DeadLetterSuppression {
    }

    /** 更新失败响应基接口。 */
    @DoNotInherit
    public sealed interface UpdateFailure<A extends ReplicatedData>
            extends UpdateResponse<A>
            permits UpdateTimeout, ModifyFailure {
    }

    /** 写一致性超时响应。 */
    public record UpdateTimeout<A extends ReplicatedData>(Key<A> key, Optional<Object> request)
            implements UpdateFailure<A> {
    }

    /** 键已被删除导致的更新拒绝响应。 */
    public record UpdateDataDeleted<A extends ReplicatedData>(Key<A> key, Optional<Object> request)
            implements UpdateResponse<A> {
    }

    /** 修改函数抛出异常时的失败响应。 */
    public record ModifyFailure<A extends ReplicatedData>(
            Key<A> key, String errorMessage, Throwable cause, Optional<Object> request)
            implements UpdateFailure<A> {
        @Override
        public String toString() {
            return "ModifyFailure [" + key + "]: " + errorMessage;
        }
    }

    /** 删除键请求。 */
    public record Delete<A extends ReplicatedData>(
            Key<A> key, WriteConsistency consistency, Optional<Object> request)
            implements Command<A>, NoSerializationVerificationNeeded {
        public Delete {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(consistency, "consistency");
            request = request == null ? Optional.empty() : request;
        }

        public Delete(Key<A> key, WriteConsistency consistency) {
            this(key, consistency, Optional.empty());
        }
    }

    /** 删除响应基接口。 */
    @DoNotInherit
    public sealed interface DeleteResponse<A extends ReplicatedData>
            extends NoSerializationVerificationNeeded
            permits DeleteSuccess, ReplicationDeleteFailure, DataDeleted {
        Key<A> key();

        Optional<Object> request();
    }

    /** 删除成功响应。 */
    public record DeleteSuccess<A extends ReplicatedData>(Key<A> key, Optional<Object> request)
            implements DeleteResponse<A> {
    }

    /** 删除直接复制超时失败响应。 */
    public record ReplicationDeleteFailure<A extends ReplicatedData>(Key<A> key, Optional<Object> request)
            implements DeleteResponse<A> {
    }

    /** 重复删除已删除键时返回的无栈追踪异常响应。 */
    public static final class DataDeleted
            extends RuntimeException
            implements NoStackTrace, DeleteResponse<ReplicatedData> {
        @Serial
        private static final long serialVersionUID = 1L;
        private final Key<ReplicatedData> key;
        private final Optional<Object> request;

        @SuppressWarnings("unchecked")
        public DataDeleted(Key<?> key, Optional<Object> request) {
            this.key = (Key<ReplicatedData>) Objects.requireNonNull(key, "key");
            this.request = request == null ? Optional.empty() : request;
        }

        @Override
        public Key<ReplicatedData> key() {
            return key;
        }

        @Override
        public Optional<Object> request() {
            return request;
        }

        @Override
        public Throwable fillInStackTrace() {
            return this;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof DataDeleted other
                    && key.equals(other.key)
                    && request.equals(other.request);
        }

        @Override
        public int hashCode() {
            return Objects.hash(key, request);
        }

        @Override
        public String toString() {
            return "DataDeleted [" + key + "]";
        }
    }

    /** 查询活跃副本数量请求。 */
    public static final class GetReplicaCount {
        public static final GetReplicaCount INSTANCE = new GetReplicaCount();

        private GetReplicaCount() {
        }
    }

    /** 活跃副本数量响应（含本机节点）。 */
    public record ReplicaCount(int n) {
    }

    /** 立即刷新积压变更并通知订阅者的控制消息。 */
    public static final class FlushChanges {
        public static final FlushChanges INSTANCE = new FlushChanges();

        private FlushChanges() {
        }
    }

    /**
     * INTERNAL API：Replicator 内部复制协议与两阶段 Gossip 摘要消息集合。
     */
    @InternalApi
    public static final class Internal {
        private Internal() {
        }

        /** 触发一轮 Gossip 摘要扩散。 */
        public enum GossipTick {
            INSTANCE
        }

        /** 触发一轮增量传播。 */
        public enum DeltaPropagationTick {
            INSTANCE
        }

        /** 触发一次已移除节点剪枝检查。 */
        public enum RemovedNodePruningTick {
            INSTANCE
        }

        /** 推进全可达逻辑时钟 tick。 */
        public enum ClockTick {
            INSTANCE
        }

        /** 携带发送节点 {@link UniqueAddress} 的内部消息标记接口。 */
        public interface SendingSystemUid {
            Optional<UniqueAddress> fromNode();
        }

        /** 携带目标节点系统 UID 的内部消息标记接口。 */
        public interface DestinationSystemUid {
            Optional<Long> toSystemUid();
        }

        /** 已删除条目的摘要常量（空 ByteString）。 */
        public static final ByteString DELETED_DIGEST = ByteString.EMPTY;

        /** 懒计算摘要占位常量。 */
        public static final ByteString LAZY_DIGEST = ByteString.copyFrom(new byte[] { 0 });

        /** 键不存在摘要占位常量。 */
        public static final ByteString NOT_FOUND_DIGEST = ByteString.copyFrom(new byte[] { -1 });

        /** 封装数据本体、剪枝状态机与因果增量版本向量的内部信封。 */
        public record DataEnvelope(
                ReplicatedData data,
                Map<UniqueAddress, PruningState> pruning,
                VersionVector deltaVersions) implements ReplicatorMessage {
            @Serial
            private static final long serialVersionUID = 1L;

            public DataEnvelope {
                Objects.requireNonNull(data, "data");
                pruning = pruning == null ? Map.of() : Map.copyOf(pruning);
                deltaVersions = deltaVersions == null ? VersionVector.EMPTY : deltaVersions;
            }

            public DataEnvelope(ReplicatedData data) {
                this(data, Map.of(), VersionVector.EMPTY);
            }

            public DataEnvelope(ReplicatedData data, Map<UniqueAddress, PruningState> pruning) {
                this(data, pruning, VersionVector.EMPTY);
            }

            public DataEnvelope withoutDeltaVersions() {
                if (deltaVersions.isEmpty()) {
                    return this;
                }
                return new DataEnvelope(data, pruning, VersionVector.EMPTY);
            }

            private VersionVector cleanedDeltaVersions(UniqueAddress from) {
                return deltaVersions.pruningCleanup(from);
            }

            public boolean needPruningFrom(UniqueAddress removedNode) {
                return data instanceof RemovedNodePruning r && r.needPruningFrom(removedNode);
            }

            public DataEnvelope initRemovedNodePruning(UniqueAddress removed, UniqueAddress owner) {
                Map<UniqueAddress, PruningState> nextPruning = new HashMap<>(pruning);
                nextPruning.put(removed, new PruningState.PruningInitialized(owner, Set.of()));
                return new DataEnvelope(data, nextPruning, cleanedDeltaVersions(removed));
            }

            public DataEnvelope prune(UniqueAddress from, PruningState.PruningPerformed pruningPerformed) {
                if (data instanceof RemovedNodePruning dataWithPruning) {
                    PruningState current = pruning.get(from);
                    if (current == null) {
                        throw new IllegalArgumentException("Pruning state must exist for [" + from + "]");
                    }
                    if (current instanceof PruningState.PruningInitialized init) {
                        ReplicatedData prunedData = dataWithPruning.prune(from, init.owner());
                        Map<UniqueAddress, PruningState> nextPruning = new HashMap<>(pruning);
                        nextPruning.put(from, pruningPerformed);
                        return new DataEnvelope(prunedData, nextPruning, cleanedDeltaVersions(from));
                    }
                }
                return this;
            }

            public DataEnvelope merge(DataEnvelope other) {
                if (other.data == DeletedData.INSTANCE) {
                    return DELETED_ENVELOPE;
                }
                Map<UniqueAddress, PruningState> mergedPruning = new HashMap<>(other.pruning);
                for (Map.Entry<UniqueAddress, PruningState> e : this.pruning.entrySet()) {
                    mergedPruning.merge(e.getKey(), e.getValue(), (thatValue, thisValue) -> thisValue.merge(thatValue));
                }
                Map<UniqueAddress, PruningState> filteredMergedPruning = new HashMap<>();
                if (!mergedPruning.isEmpty()) {
                    long currentTime = System.currentTimeMillis();
                    for (Map.Entry<UniqueAddress, PruningState> e : mergedPruning.entrySet()) {
                        PruningState ps = e.getValue();
                        if (!(ps instanceof PruningState.PruningPerformed p && p.isObsolete(currentTime))) {
                            filteredMergedPruning.put(e.getKey(), ps);
                        }
                    }
                }

                VersionVector cleanedDV = this.deltaVersions;
                VersionVector cleanedOtherDV = other.deltaVersions;
                for (UniqueAddress removedNode : mergedPruning.keySet()) {
                    cleanedDV = cleanedDV.pruningCleanup(removedNode);
                    cleanedOtherDV = cleanedOtherDV.pruningCleanup(removedNode);
                }
                VersionVector mergedDeltaVersions = cleanedDV.merge(cleanedOtherDV);

                DataEnvelope base = new DataEnvelope(
                        cleaned(this.data, mergedPruning),
                        filteredMergedPruning,
                        mergedDeltaVersions);
                return base.mergeCleaned(cleaned(other.data, mergedPruning));
            }

            public DataEnvelope merge(ReplicatedData otherData) {
                if (otherData == DeletedData.INSTANCE) {
                    return DELETED_ENVELOPE;
                }
                return mergeCleaned(cleaned(otherData, pruning));
            }

            private DataEnvelope mergeCleaned(ReplicatedData cleanedOther) {
                ReplicatedData mergedData;
                if (cleanedOther instanceof ReplicatedDelta delta) {
                    if (this.data instanceof DeltaReplicatedData drd) {
                        mergedData = drd.mergeDelta(delta);
                    } else {
                        throw new IllegalArgumentException("Expected DeltaReplicatedData");
                    }
                } else {
                    mergedData = this.data.mergeData(cleanedOther);
                }
                if (this.data.getClass() != mergedData.getClass()) {
                    throw new IllegalArgumentException(
                            "Wrong type, existing type [" + this.data.getClass().getName()
                                    + "], got [" + mergedData.getClass().getName() + "]");
                }
                return new DataEnvelope(mergedData, pruning, deltaVersions);
            }

            boolean hasPruningPerformed() {
                if (pruning.isEmpty()) {
                    return false;
                }
                for (PruningState ps : pruning.values()) {
                    if (ps instanceof PruningState.PruningPerformed) {
                        return true;
                    }
                }
                return false;
            }

            ReplicatedDelta cleanDelta(ReplicatedDelta d) {
                if (pruning.isEmpty()) {
                    return d;
                }
                return (ReplicatedDelta) cleaned(d, pruning);
            }

            DataEnvelope cleanedIfNeeded() {
                if (pruning.isEmpty() || data == DeletedData.INSTANCE) {
                    return this;
                }
                long currentTime = System.currentTimeMillis();
                Map<UniqueAddress, PruningState> filteredPruning = new HashMap<>();
                boolean removedObsolete = false;
                for (Map.Entry<UniqueAddress, PruningState> e : pruning.entrySet()) {
                    PruningState ps = e.getValue();
                    if (ps instanceof PruningState.PruningPerformed p && p.isObsolete(currentTime)) {
                        removedObsolete = true;
                    } else {
                        filteredPruning.put(e.getKey(), ps);
                    }
                }
                VersionVector cleanedDV = deltaVersions;
                for (UniqueAddress removedNode : pruning.keySet()) {
                    cleanedDV = cleanedDV.pruningCleanup(removedNode);
                }
                ReplicatedData cleanedData = cleaned(data, pruning);
                if (!removedObsolete && cleanedData == data && cleanedDV.equals(deltaVersions)) {
                    return this;
                }
                return new DataEnvelope(cleanedData, filteredPruning, cleanedDV);
            }

            private static ReplicatedData cleaned(ReplicatedData c, Map<UniqueAddress, PruningState> p) {
                ReplicatedData acc = c;
                if (p.isEmpty()) {
                    return acc;
                }
                for (Map.Entry<UniqueAddress, PruningState> e : p.entrySet()) {
                    if (e.getValue() instanceof PruningState.PruningPerformed) {
                        acc = cleanRemovedNode(acc, e.getKey());
                    }
                }
                return acc;
            }

            private static ReplicatedData cleanRemovedNode(ReplicatedData data, UniqueAddress removed) {
                if (data instanceof RemovedNodePruning rnp) {
                    return rnp.needPruningFrom(removed) ? rnp.pruningCleanup(removed) : rnp;
                }
                if (data instanceof ORSet.DeltaOp deltaOp) {
                    return cleanORSetDelta(deltaOp, removed);
                }
                return data;
            }

            @SuppressWarnings("unchecked")
            private static ORSet.DeltaOp cleanORSetDelta(ORSet.DeltaOp delta, UniqueAddress removed) {
                if (delta instanceof ORSet.AddDeltaOp<?> addOp) {
                    ORSet<Object> u = (ORSet<Object>) addOp.underlying();
                    return u.needPruningFrom(removed) ? new ORSet.AddDeltaOp<>(u.pruningCleanup(removed)) : addOp;
                }
                if (delta instanceof ORSet.RemoveDeltaOp<?> remOp) {
                    ORSet<Object> u = (ORSet<Object>) remOp.underlying();
                    Map.Entry<Object, VersionVector> head = u.elementsMap().entrySet().iterator().next();
                    VersionVector dot = head.getValue();
                    if (u.needPruningFrom(removed) || dot.needPruningFrom(removed)) {
                        return new ORSet.RemoveDeltaOp<>(new ORSet<>(
                                Map.of(head.getKey(), dot.pruningCleanup(removed)),
                                u.vvector().pruningCleanup(removed)));
                    }
                    return remOp;
                }
                if (delta instanceof ORSet.FullStateDeltaOp<?> fullOp) {
                    ORSet<Object> u = (ORSet<Object>) fullOp.underlying();
                    return u.needPruningFrom(removed) ? new ORSet.FullStateDeltaOp<>(u.pruningCleanup(removed)) : fullOp;
                }
                if (delta instanceof ORSet.DeltaGroup<?> group) {
                    boolean changed = false;
                    List<ORSet.DeltaOp> cleanedOps = new ArrayList<>(group.ops().size());
                    for (ORSet.DeltaOp elem : group.ops()) {
                        ORSet.DeltaOp cleanedElem = cleanORSetDelta(elem, removed);
                        if (cleanedElem != elem) {
                            changed = true;
                        }
                        cleanedOps.add(cleanedElem);
                    }
                    return changed ? new ORSet.DeltaGroup<>(cleanedOps) : group;
                }
                return delta;
            }

            public DataEnvelope addSeen(Address node) {
                boolean changed = false;
                Map<UniqueAddress, PruningState> nextPruning = new HashMap<>(pruning.size());
                for (Map.Entry<UniqueAddress, PruningState> e : pruning.entrySet()) {
                    PruningState prev = e.getValue();
                    PruningState next = prev.addSeen(node);
                    if (next != prev) {
                        changed = true;
                    }
                    nextPruning.put(e.getKey(), next);
                }
                return changed ? new DataEnvelope(data, nextPruning, deltaVersions) : this;
            }

            public int estimatedSizeWithoutData() {
                int sum = deltaVersions.estimatedSize();
                for (PruningState ps : pruning.values()) {
                    sum += ps.estimatedSize() + EstimatedSize.UNIQUE_ADDRESS;
                }
                return sum;
            }
        }

        /** 标识条目已被删除的墓碑 CRDT 单例。 */
        public static final class DeletedData implements ReplicatedData, ReplicatedDataSerialization {
            @Serial
            private static final long serialVersionUID = 1L;
            public static final DeletedData INSTANCE = new DeletedData();

            private DeletedData() {
            }

            @Override
            public ReplicatedData mergeData(ReplicatedData that) {
                return INSTANCE;
            }

            @Serial
            private Object readResolve() {
                return INSTANCE;
            }
        }

        /** 已删除条目的共享信封单例。 */
        public static final DataEnvelope DELETED_ENVELOPE = new DataEnvelope(DeletedData.INSTANCE);

        /** 内部直接写消息。 */
        public record Write(String key, DataEnvelope envelope, Optional<UniqueAddress> fromNode)
                implements ReplicatorMessage, SendingSystemUid {
            @Serial
            private static final long serialVersionUID = 1L;
        }

        /** 内部直接写确认。 */
        public static final class WriteAck implements ReplicatorMessage, DeadLetterSuppression {
            @Serial
            private static final long serialVersionUID = 1L;
            public static final WriteAck INSTANCE = new WriteAck();

            private WriteAck() {
            }

            @Serial
            private Object readResolve() {
                return INSTANCE;
            }
        }

        /** 内部直接写拒绝确认。 */
        public static final class WriteNack implements ReplicatorMessage, DeadLetterSuppression {
            @Serial
            private static final long serialVersionUID = 1L;
            public static final WriteNack INSTANCE = new WriteNack();

            private WriteNack() {
            }

            @Serial
            private Object readResolve() {
                return INSTANCE;
            }
        }

        /** 内部直接读消息。 */
        public record Read(String key, Optional<UniqueAddress> fromNode)
                implements ReplicatorMessage, SendingSystemUid {
            @Serial
            private static final long serialVersionUID = 1L;
        }

        /** 内部直接读响应。 */
        public record ReadResult(Optional<DataEnvelope> envelope)
                implements ReplicatorMessage, DeadLetterSuppression {
            @Serial
            private static final long serialVersionUID = 1L;
        }

        /** ReadAggregator 合并多副本后回写本地节点的 ReadRepair 内部消息。 */
        public record ReadRepair(String key, DataEnvelope envelope) {
        }

        /** 本地完成 ReadRepair 后的确认消息。 */
        public enum ReadRepairAck {
            INSTANCE
        }

        /** 测试用开关：启用或禁用周期性全量摘要 Gossip。 */
        public record TestFullStateGossip(boolean enabled) {
        }

        /** {@link Status} 中的单键摘要与活跃时间戳条目。 */
        public record DigestEntry(ByteString digest, long usedTimestamp) {
        }

        /** {@link Gossip} 中的单键数据信封与活跃时间戳条目。 */
        public record GossipEntry(DataEnvelope envelope, long usedTimestamp) {
        }

        /** Gossip 第一阶段摘要消息。 */
        public record Status(
                Map<String, DigestEntry> digests,
                int chunk,
                int totChunks,
                Optional<Long> toSystemUid,
                Optional<Long> fromSystemUid)
                implements ReplicatorMessage, DestinationSystemUid {
            @Serial
            private static final long serialVersionUID = 1L;
        }

        /** Gossip 第二阶段增量数据交换消息。 */
        public record Gossip(
                Map<String, GossipEntry> updatedData,
                boolean sendBack,
                Optional<Long> toSystemUid,
                Optional<Long> fromSystemUid)
                implements ReplicatorMessage, DestinationSystemUid {
            @Serial
            private static final long serialVersionUID = 1L;
        }

        /** 单键 Delta 传播单元，携带因果序列号范围。 */
        public record Delta(DataEnvelope dataEnvelope, long fromSeqNr, long toSeqNr) {
            public boolean requiresCausalDeliveryOfDeltas() {
                return dataEnvelope.data() instanceof RequiresCausalDeliveryOfDeltas;
            }
        }

        /** 周期性或直接写入触发的 Delta 批量传播消息。 */
        public record DeltaPropagation(
                UniqueAddress fromNodeAddress, boolean reply, Map<String, Delta> deltas)
                implements ReplicatorMessage, SendingSystemUid {
            @Serial
            private static final long serialVersionUID = 1L;

            /** 当 {@link DeltaReplicatedData#delta()} 返回空时的占位增量，用于保持因果序列号连续。 */
            public static final ReplicatedDelta NO_DELTA_PLACEHOLDER = new NoDeltaPlaceholder();

            @Override
            public Optional<UniqueAddress> fromNode() {
                return Optional.of(fromNodeAddress);
            }

            private static final class NoDeltaPlaceholder
                    implements DeltaReplicatedData, RequiresCausalDeliveryOfDeltas, ReplicatedDelta {
                @Override
                public ReplicatedData mergeData(ReplicatedData that) {
                    return this;
                }

                @Override
                public ReplicatedData mergeDelta(ReplicatedDelta thatDelta) {
                    return this;
                }

                @Override
                public DeltaReplicatedData zero() {
                    return this;
                }

                @Override
                public Optional<? extends ReplicatedDelta> delta() {
                    return Optional.empty();
                }

                @Override
                public ReplicatedData resetDelta() {
                    return this;
                }

                @Override
                public String toString() {
                    return "NoDeltaPlaceholder";
                }
            }
        }

        /** 因缺少前置因果增量导致的 Delta 拒绝确认。 */
        public static final class DeltaNack implements ReplicatorMessage, DeadLetterSuppression {
            @Serial
            private static final long serialVersionUID = 1L;
            public static final DeltaNack INSTANCE = new DeltaNack();

            private DeltaNack() {
            }

            @Serial
            private Object readResolve() {
                return INSTANCE;
            }
        }
    }

    private record DataEntry(Internal.DataEnvelope envelope, ByteString digest, long usedTimestamp) {
    }

    private final ReplicatorSettings settings;
    private final Cluster cluster;
    private final Address selfAddress;
    private final UniqueAddress selfUniqueAddress;
    private final Optional<Long> selfFromSystemUid;
    private final PayloadSizeAggregator payloadSizeAggregator;
    private final Serializer envelopeSerializer;
    private final long maxPruningDisseminationNanos;
    private final Map<String, Duration> expiryWildcards;
    private final boolean expiryEnabled;
    private final Cancellable gossipTask;
    private final Cancellable notifyTask;
    private final Optional<Cancellable> pruningTask;
    private final Cancellable clockTask;
    private final Optional<Cancellable> deltaPropagationTask;
    private final DeltaPropagationSelector deltaPropagationSelector;

    private final TreeSet<UniqueAddress> nodes = new TreeSet<>();
    private final TreeSet<Member> membersByAge = new TreeSet<>(Member.AGE_ORDERING);
    private final TreeSet<UniqueAddress> weaklyUpNodes = new TreeSet<>();
    private final TreeSet<UniqueAddress> joiningNodes = new TreeSet<>();
    private final TreeSet<UniqueAddress> exitingNodes = new TreeSet<>();
    private final Set<UniqueAddress> knownSenderNodes = new HashSet<>();
    private final Map<UniqueAddress, Long> removedNodes = new HashMap<>();
    private final TreeSet<Member> leader = new TreeSet<>(Member.LEADER_STATUS_ORDERING);
    private final Set<UniqueAddress> unreachable = new HashSet<>();

    private final Map<String, DataEntry> dataEntries = new HashMap<>();
    private final Set<String> changed = new HashSet<>();
    private final Map<String, Set<ActorRef>> subscribers = new HashMap<>();
    private final Map<String, Set<ActorRef>> newSubscribers = new HashMap<>();
    private final Map<String, Key<?>> subscriptionKeys = new HashMap<>();
    private final Map<String, Set<ActorRef>> wildcardSubscribers = new HashMap<>();

    private long currentUsedTimestamp;
    private long previousClockTime = System.nanoTime();
    private long allReachableClockTime = 0L;
    private long statusCount = 0L;
    private int statusTotChunks = 0;
    private boolean fullStateGossipEnabled = true;
    private ActorRef replyTo;

    /** 创建 {@link Replicator} 的 {@link Props}。 */
    public static Props props(ReplicatorSettings settings) {
        Props p = Props.create(Replicator.class, () -> new Replicator(settings)).withDeploy(Deploy.local);
        return settings.dispatcher().isEmpty() ? p : p.withDispatcher(settings.dispatcher());
    }

    private Replicator(ReplicatorSettings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.cluster = Cluster.get(getContext().system());
        this.selfAddress = cluster.selfAddress();
        this.selfUniqueAddress = cluster.selfUniqueAddress();
        this.selfFromSystemUid = Optional.of(selfUniqueAddress.longUid());
        this.knownSenderNodes.add(selfUniqueAddress);

        if (cluster.isTerminated()) {
            throw new IllegalArgumentException("Cluster node must not be terminated");
        }
        if (!cluster.selfRoles().containsAll(settings.roles())) {
            throw new IllegalArgumentException("This cluster member [" + selfAddress + "] with roles ["
                    + String.join(", ", cluster.selfRoles()) + "] doesn't have all the roles ["
                    + String.join(", ", settings.roles()) + "]");
        }

        try {
            this.envelopeSerializer = SerializationExtension.INSTANCE.get(getContext().system())
                    .serializerFor(Internal.DataEnvelope.class);
        } catch (NotSerializableException e) {
            throw new IllegalStateException("No serializer configured for DataEnvelope", e);
        }

        Config sysCfg = getContext().system().settings().config();
        int maxFrameSize = sysCfg.hasPath("tapio.remote.classic.netty.tcp.maximum-frame-size")
                ? sysCfg.getBytes("tapio.remote.classic.netty.tcp.maximum-frame-size").intValue()
                : 128000;
        int sizeExceeding = settings.logDataSizeExceeding().orElse(Integer.MAX_VALUE);
        this.payloadSizeAggregator = new PayloadSizeAggregator(log(), sizeExceeding, maxFrameSize);

        this.maxPruningDisseminationNanos = settings.maxPruningDissemination().toNanos();
        this.expiryWildcards = new HashMap<>();
        for (Map.Entry<String, Duration> e : settings.expiryKeys().entrySet()) {
            if (isWildcard(e.getKey())) {
                expiryWildcards.put(dropWildcard(e.getKey()), e.getValue());
            }
        }
        this.expiryEnabled = !settings.expiryKeys().isEmpty();
        this.currentUsedTimestamp = expiryEnabled ? System.currentTimeMillis() : 0L;

        this.gossipTask = getContext().system().scheduler().scheduleWithFixedDelay(
                settings.gossipInterval(),
                settings.gossipInterval(),
                getSelf(),
                Internal.GossipTick.INSTANCE,
                getContext().dispatcher(),
                getSelf());
        this.notifyTask = getContext().system().scheduler().scheduleWithFixedDelay(
                settings.notifySubscribersInterval(),
                settings.notifySubscribersInterval(),
                getSelf(),
                FlushChanges.INSTANCE,
                getContext().dispatcher(),
                getSelf());
        if (settings.pruningInterval().compareTo(Duration.ZERO) > 0) {
            this.pruningTask = Optional.of(getContext().system().scheduler().scheduleWithFixedDelay(
                    settings.pruningInterval(),
                    settings.pruningInterval(),
                    getSelf(),
                    Internal.RemovedNodePruningTick.INSTANCE,
                    getContext().dispatcher(),
                    getSelf()));
        } else {
            this.pruningTask = Optional.empty();
        }
        this.clockTask = getContext().system().scheduler().scheduleWithFixedDelay(
                settings.gossipInterval(),
                settings.gossipInterval(),
                getSelf(),
                Internal.ClockTick.INSTANCE,
                getContext().dispatcher(),
                getSelf());

        this.deltaPropagationSelector = new DeltaPropagationSelector() {
            @Override
            public int gossipIntervalDivisor() {
                return 5;
            }

            @Override
            public List<UniqueAddress> allNodes() {
                List<UniqueAddress> result = new ArrayList<>();
                for (UniqueAddress ua : Replicator.this.allNodes()) {
                    if (!unreachable.contains(ua)) {
                        result.add(ua);
                    }
                }
                return result;
            }

            @Override
            public int maxDeltaSize() {
                return settings.maxDeltaSize();
            }

            @Override
            public Internal.DeltaPropagation createDeltaPropagation(Map<String, DeltaEntry> deltas) {
                Map<String, Internal.Delta> map = new HashMap<>();
                for (Map.Entry<String, DeltaEntry> entry : deltas.entrySet()) {
                    DeltaEntry de = entry.getValue();
                    if (de.delta() != Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER) {
                        Optional<Internal.DataEnvelope> existing = getData(entry.getKey());
                        Internal.DataEnvelope env;
                        if (existing.isPresent()) {
                            Internal.DataEnvelope e = existing.get();
                            if (!(de.delta() instanceof RequiresCausalDeliveryOfDeltas)
                                    && e.data() instanceof RemovedNodePruning
                                    && e.hasPruningPerformed()) {
                                env = e;
                            } else {
                                env = new Internal.DataEnvelope(de.delta(), e.pruning(), e.deltaVersions());
                            }
                        } else {
                            env = new Internal.DataEnvelope(de.delta());
                        }
                        map.put(entry.getKey(), new Internal.Delta(env, de.fromSeqNr(), de.toSeqNr()));
                    }
                }
                return new Internal.DeltaPropagation(selfUniqueAddress, false, map);
            }
        };

        if (settings.deltaCrdtEnabled()) {
            Duration divided = settings.gossipInterval().dividedBy(deltaPropagationSelector.gossipIntervalDivisor());
            Duration deltaInterval = divided.compareTo(Duration.ofMillis(200)) < 0
                    ? Duration.ofMillis(200)
                    : divided;
            this.deltaPropagationTask = Optional.of(getContext().system().scheduler().scheduleWithFixedDelay(
                    deltaInterval,
                    deltaInterval,
                    getSelf(),
                    Internal.DeltaPropagationTick.INSTANCE,
                    getContext().dispatcher(),
                    getSelf()));
        } else {
            this.deltaPropagationTask = Optional.empty();
        }
    }

    @Override
    protected void aroundReceive(PartialFunction<Object, Void> receive, Object message) throws Exception {
        replyTo = getSender();
        try {
            super.aroundReceive(receive, message);
        } finally {
            replyTo = null;
        }
    }

    @Override
    public void preStart() {
        cluster.subscribe(
                getSelf(),
                ClusterEvent.SubscriptionInitialStateMode.InitialStateAsEvents,
                ClusterEvent.MemberEvent.class,
                ClusterEvent.ClusterShuttingDown.class,
                ClusterEvent.ReachabilityEvent.class);
    }

    @Override
    public void postStop() throws Exception {
        super.postStop();
        cluster.unsubscribe(getSelf());
        gossipTask.cancel();
        deltaPropagationTask.ifPresent(Cancellable::cancel);
        notifyTask.cancel();
        pruningTask.ifPresent(Cancellable::cancel);
        clockTask.cancel();
    }

    @Override
    @SuppressWarnings("unchecked")
    public Receive createReceive() {
        return receiveBuilder()
                .match(Internal.DestinationSystemUid.class, this::onDestinationSystemUid)
                .match(Internal.SendingSystemUid.class, this::onSendingSystemUid)
                .match(Get.class, g -> receiveGet((Get<ReplicatedData>) g))
                .match(Update.class, u -> receiveUpdate((Update<ReplicatedData>) u))
                .match(Internal.ReadRepair.class, rr -> receiveReadRepair(rr.key(), rr.envelope()))
                .match(FlushChanges.class, ignored -> receiveFlushChanges())
                .match(Internal.DeltaPropagationTick.class, ignored -> receiveDeltaPropagationTick())
                .match(Internal.GossipTick.class, ignored -> receiveGossipTick())
                .match(Internal.ClockTick.class, ignored -> receiveClockTick())
                .match(Subscribe.class, s -> receiveSubscribe((Subscribe<ReplicatedData>) s))
                .match(Unsubscribe.class, u -> receiveUnsubscribe((Unsubscribe<ReplicatedData>) u))
                .match(Terminated.class, t -> receiveTerminated(t.actor()))
                .match(ClusterEvent.MemberEvent.class, this::receiveMemberEvent)
                .match(ClusterEvent.ClusterShuttingDown.class, ignored -> receiveMemberRemoved(cluster.selfMember()))
                .match(ClusterEvent.UnreachableMember.class, um -> receiveUnreachable(um.member()))
                .match(ClusterEvent.ReachableMember.class, rm -> receiveReachable(rm.member()))
                .match(GetKeyIds.class, ignored -> receiveGetKeyIds())
                .match(Delete.class, d -> receiveDelete((Delete<ReplicatedData>) d))
                .match(Internal.RemovedNodePruningTick.class, ignored -> receiveRemovedNodePruningTick())
                .match(GetReplicaCount.class, ignored -> receiveGetReplicaCount())
                .match(Internal.TestFullStateGossip.class, t -> fullStateGossipEnabled = t.enabled())
                .build();
    }

    private void onDestinationSystemUid(Internal.DestinationSystemUid msg) {
        if (msg.toSystemUid().isPresent() && !msg.toSystemUid().get().equals(selfUniqueAddress.longUid())) {
            log().info(
                    "Ignoring message [{}] from [{}] intended for system uid [{}], self uid is [{}]",
                    msg.getClass().getSimpleName(),
                    replyTo,
                    msg.toSystemUid().get(),
                    selfUniqueAddress.longUid());
            return;
        }
        if (msg instanceof Internal.Status s) {
            receiveStatus(s.digests(), s.chunk(), s.totChunks(), s.fromSystemUid());
        } else if (msg instanceof Internal.Gossip g) {
            receiveGossip(g.updatedData(), g.sendBack(), g.fromSystemUid());
        }
    }

    private void onSendingSystemUid(Internal.SendingSystemUid msg) {
        if (msg.fromNode().isPresent() && !isKnownNode(msg.fromNode().get())) {
            log().info(
                    "Ignoring message [{}] from [{}] unknown node [{}]",
                    msg.getClass().getSimpleName(),
                    replyTo,
                    msg.fromNode().get());
            return;
        }
        if (msg instanceof Internal.Read r) {
            receiveRead(r.key());
        } else if (msg instanceof Internal.Write w) {
            receiveWrite(w.key(), w.envelope());
        } else if (msg instanceof Internal.DeltaPropagation dp) {
            receiveDeltaPropagation(dp.fromNodeAddress(), dp.reply(), dp.deltas());
        }
    }

    private TreeSet<UniqueAddress> allNodes() {
        TreeSet<UniqueAddress> all = new TreeSet<>(nodes);
        all.addAll(weaklyUpNodes);
        return all;
    }

    private boolean isKnownNode(UniqueAddress node) {
        return knownSenderNodes.contains(node);
    }

    private boolean isLeader() {
        return !leader.isEmpty()
                && leader.first().address().equals(selfAddress)
                && leader.first().status() == MemberStatus.Up;
    }

    private boolean matchingRole(Member m) {
        return settings.roles().isEmpty() || settings.roles().stream().allMatch(m::hasRole);
    }

    private List<UniqueAddress> nodesForReadWrite(boolean excludeExiting) {
        if (excludeExiting && !exitingNodes.isEmpty()) {
            if (settings.preferOldest()) {
                List<UniqueAddress> res = new ArrayList<>();
                for (Member m : membersByAge) {
                    if (!exitingNodes.contains(m.uniqueAddress())) {
                        res.add(m.uniqueAddress());
                    }
                }
                return res;
            }
            List<UniqueAddress> res = new ArrayList<>();
            for (UniqueAddress ua : nodes) {
                if (!exitingNodes.contains(ua)) {
                    res.add(ua);
                }
            }
            return res;
        }
        if (settings.preferOldest()) {
            List<UniqueAddress> res = new ArrayList<>(membersByAge.size());
            for (Member m : membersByAge) {
                res.add(m.uniqueAddress());
            }
            return res;
        }
        return new ArrayList<>(nodes);
    }

    private void receiveGet(Get<ReplicatedData> g) {
        Key<ReplicatedData> key = g.key();
        Optional<Internal.DataEnvelope> localValue = getData(key.id());
        log().debug("Received Get for key [{}].", key);
        updateUsedTimestamp(key.id(), currentUsedTimestamp);
        if (isLocalGet(g.consistency())) {
            Object reply;
            if (localValue.isEmpty()) {
                reply = new NotFound<>(key, g.request());
            } else if (localValue.get().data() == Internal.DeletedData.INSTANCE) {
                reply = new GetDataDeleted<>(key, g.request());
            } else {
                reply = new GetSuccess<>(key, g.request(), localValue.get().data());
            }
            replyTo.tell(reply, getSelf());
        } else {
            boolean excludeExiting = g.consistency() instanceof ReadMajorityPlus || g.consistency() instanceof ReadAll;
            getContext().actorOf(ReadAggregator.props(
                    key,
                    g.consistency(),
                    g.request(),
                    selfUniqueAddress,
                    nodesForReadWrite(excludeExiting),
                    unreachable,
                    !settings.preferOldest(),
                    localValue,
                    replyTo).withDispatcher(getContext().props().dispatcher()));
        }
    }

    private boolean isLocalGet(ReadConsistency c) {
        if (c instanceof ReadLocal) {
            return true;
        }
        if (c instanceof ReadMajority || c instanceof ReadAll) {
            return nodes.isEmpty();
        }
        return false;
    }

    private void receiveRead(String key) {
        replyTo.tell(new Internal.ReadResult(getData(key)), getSelf());
    }

    private void receiveUpdate(Update<ReplicatedData> u) {
        Key<ReplicatedData> key = u.key();
        Optional<Internal.DataEnvelope> localValue = getData(key.id());
        Internal.DataEnvelope nextEnvelope;
        ReplicatedDelta delta = null;
        try {
            if (localValue.isPresent() && localValue.get().data() == Internal.DeletedData.INSTANCE) {
                log().debug("Received Update for deleted key [{}].", key);
                replyTo.tell(new UpdateDataDeleted<>(key, u.request()), getSelf());
                return;
            } else if (localValue.isPresent()) {
                Internal.DataEnvelope existingEnv = localValue.get();
                ReplicatedData existing = existingEnv.data();
                ReplicatedData updated = u.applyModify(Optional.of(existing));
                if (updated == Internal.DeletedData.INSTANCE) {
                    throw new IllegalArgumentException("Update modify must not return DeletedData for key [" + key + "]");
                }
                if (updated instanceof DeltaReplicatedData drd && settings.deltaCrdtEnabled()) {
                    delta = drd.delta().isPresent()
                            ? existingEnv.cleanDelta(drd.delta().get())
                            : Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER;
                    nextEnvelope = existingEnv.merge(drd.resetDelta());
                } else {
                    nextEnvelope = existingEnv.merge(updated);
                }
            } else {
                ReplicatedData updated = u.applyModify(Optional.empty());
                if (updated == Internal.DeletedData.INSTANCE) {
                    throw new IllegalArgumentException("Update modify must not return DeletedData for key [" + key + "]");
                }
                if (updated instanceof DeltaReplicatedData drd && settings.deltaCrdtEnabled()) {
                    delta = drd.delta().isPresent()
                            ? drd.delta().get()
                            : Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER;
                    nextEnvelope = new Internal.DataEnvelope(drd.resetDelta());
                } else {
                    nextEnvelope = new Internal.DataEnvelope(updated);
                }
            }
        } catch (Throwable t) {
            if (!io.github.espen7.tapio.util.NonFatal.apply(t)) {
                io.github.espen7.tapio.actor.ActorCell.throwUnchecked(t);
            }
            log().debug("Received Update for key [{}], failed: {}", key, t.getMessage());
            replyTo.tell(new ModifyFailure<>(key, "Update failed: " + t.getMessage(), t, u.request()), getSelf());
            return;
        }

        log().debug("Received Update for key [{}].", key);
        if (delta != null) {
            deltaPropagationSelector.update(key.id(), delta);
        }

        Internal.DataEnvelope newEnvelope = setData(key.id(), nextEnvelope);
        updateUsedTimestamp(key.id(), currentUsedTimestamp);

        if (isLocalUpdate(u.consistency())) {
            replyTo.tell(new UpdateSuccess<>(key, u.request()), getSelf());
        } else {
            Internal.DataEnvelope writeEnvelope;
            Internal.Delta writeDelta = null;
            if (delta == null || delta == Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER) {
                writeEnvelope = newEnvelope;
            } else if (delta instanceof RequiresCausalDeliveryOfDeltas) {
                long v = deltaPropagationSelector.currentVersion(key.id());
                writeEnvelope = newEnvelope;
                writeDelta = new Internal.Delta(
                        new Internal.DataEnvelope(delta, newEnvelope.pruning(), newEnvelope.deltaVersions()), v, v);
            } else if (newEnvelope.data() instanceof RemovedNodePruning && newEnvelope.hasPruningPerformed()) {
                writeEnvelope = newEnvelope;
            } else {
                writeEnvelope = new Internal.DataEnvelope(delta, newEnvelope.pruning(), newEnvelope.deltaVersions());
            }

            boolean shuffle = !(settings.preferOldest()
                    || (writeDelta != null && writeDelta.requiresCausalDeliveryOfDeltas()));
            boolean excludeExiting = u.consistency() instanceof WriteMajorityPlus
                    || u.consistency() instanceof WriteAll;
            getContext().actorOf(WriteAggregator.props(
                    key,
                    writeEnvelope,
                    writeDelta,
                    u.consistency(),
                    u.request(),
                    selfUniqueAddress,
                    nodesForReadWrite(excludeExiting),
                    unreachable,
                    shuffle,
                    replyTo).withDispatcher(getContext().props().dispatcher()));
        }
    }

    private boolean isLocalUpdate(WriteConsistency c) {
        if (c instanceof WriteLocal) {
            return true;
        }
        if (c instanceof WriteMajority || c instanceof WriteAll) {
            return nodes.isEmpty();
        }
        return false;
    }

    private void receiveWrite(String key, Internal.DataEnvelope envelope) {
        writeAndStore(key, envelope, true);
    }

    private void writeAndStore(String key, Internal.DataEnvelope writeEnvelope, boolean reply) {
        Optional<Internal.DataEnvelope> result = write(key, writeEnvelope);
        if (reply) {
            replyTo.tell(result.isPresent() ? Internal.WriteAck.INSTANCE : Internal.WriteNack.INSTANCE, getSelf());
        }
    }

    private Optional<Internal.DataEnvelope> write(String key, Internal.DataEnvelope writeEnvelope) {
        Optional<Internal.DataEnvelope> existing = getData(key);
        if (existing.isPresent()) {
            Internal.DataEnvelope env = existing.get();
            if (env == writeEnvelope) {
                return existing;
            }
            if (env.data() == Internal.DeletedData.INSTANCE) {
                return Optional.of(Internal.DELETED_ENVELOPE);
            }
            try {
                Internal.DataEnvelope merged = env.merge(writeEnvelope).addSeen(selfAddress);
                return Optional.of(setData(key, merged));
            } catch (IllegalArgumentException e) {
                log().warning("Couldn't merge [{}], due to: {}", key, e.getMessage());
                return Optional.empty();
            }
        } else {
            Internal.DataEnvelope resolved;
            if (writeEnvelope.data() instanceof ReplicatedDelta rd) {
                resolved = new Internal.DataEnvelope(rd.zero()).merge(writeEnvelope);
            } else if (!writeEnvelope.pruning().isEmpty()) {
                resolved = writeEnvelope.cleanedIfNeeded();
            } else {
                resolved = writeEnvelope;
            }
            return Optional.of(setData(key, resolved.addSeen(selfAddress)));
        }
    }

    private void receiveReadRepair(String key, Internal.DataEnvelope writeEnvelope) {
        writeAndStore(key, writeEnvelope, false);
        replyTo.tell(Internal.ReadRepairAck.INSTANCE, getSelf());
    }

    private void receiveGetKeyIds() {
        Set<String> ids = new HashSet<>();
        for (Map.Entry<String, DataEntry> e : dataEntries.entrySet()) {
            if (e.getValue().envelope().data() != Internal.DeletedData.INSTANCE) {
                ids.add(e.getKey());
            }
        }
        replyTo.tell(new GetKeyIdsResult(ids), getSelf());
    }

    private void receiveDelete(Delete<ReplicatedData> d) {
        Key<ReplicatedData> key = d.key();
        Optional<Internal.DataEnvelope> existing = getData(key.id());
        if (existing.isPresent() && existing.get().data() == Internal.DeletedData.INSTANCE) {
            replyTo.tell(new DataDeleted(key, d.request()), getSelf());
            return;
        }
        setData(key.id(), Internal.DELETED_ENVELOPE);
        updateUsedTimestamp(key.id(), currentUsedTimestamp);
        payloadSizeAggregator.remove(key.id());
        if (isLocalUpdate(d.consistency())) {
            replyTo.tell(new DeleteSuccess<>(key, d.request()), getSelf());
        } else {
            boolean excludeExiting = d.consistency() instanceof WriteMajorityPlus
                    || d.consistency() instanceof WriteAll;
            getContext().actorOf(WriteAggregator.props(
                    key,
                    Internal.DELETED_ENVELOPE,
                    null,
                    d.consistency(),
                    d.request(),
                    selfUniqueAddress,
                    nodesForReadWrite(excludeExiting),
                    unreachable,
                    !settings.preferOldest(),
                    replyTo).withDispatcher(getContext().props().dispatcher()));
        }
    }

    private boolean hasNewPruningPerformed(
            Optional<Internal.DataEnvelope> oldEnvelope, Internal.DataEnvelope newEnvelope) {
        for (Map.Entry<UniqueAddress, PruningState> e : newEnvelope.pruning().entrySet()) {
            if (e.getValue() instanceof PruningState.PruningPerformed) {
                boolean existed = oldEnvelope.isPresent()
                        && oldEnvelope.get().pruning().get(e.getKey()) instanceof PruningState.PruningPerformed;
                if (!existed) {
                    return true;
                }
            }
        }
        return false;
    }

    private Internal.DataEnvelope setData(String key, Internal.DataEnvelope envelope) {
        Internal.DataEnvelope newEnvelope = envelope;
        if (settings.deltaCrdtEnabled()) {
            if (!envelope.pruning().isEmpty()
                    && envelope.data() instanceof DeltaReplicatedData
                    && hasNewPruningPerformed(getData(key), envelope)) {
                deltaPropagationSelector.update(key, Internal.DeltaPropagation.NO_DELTA_PLACEHOLDER);
            }
            VersionVector deltaVersions = envelope.deltaVersions();
            long currVersion = deltaPropagationSelector.currentVersion(key);
            if (currVersion != 0L && currVersion != deltaVersions.versionAt(selfUniqueAddress)) {
                VersionVector mergedDV = deltaVersions.merge(VersionVector.create(selfUniqueAddress, currVersion));
                newEnvelope = new Internal.DataEnvelope(envelope.data(), envelope.pruning(), mergedDV);
            }
        }

        ByteString dig;
        if (hasSubscriber(key) && !changed.contains(key)) {
            ByteString oldDigest = getDigest(key);
            DigestAndSize computed = digest(newEnvelope);
            payloadSizeAggregator.updatePayloadSize(key, computed.size());
            if (!computed.digest().equals(oldDigest)) {
                changed.add(key);
            }
            dig = computed.digest();
        } else if (newEnvelope.data() == Internal.DeletedData.INSTANCE) {
            dig = Internal.DELETED_DIGEST;
        } else {
            dig = Internal.LAZY_DIGEST;
        }

        dataEntries.put(key, new DataEntry(newEnvelope, dig, getUsedTimestamp(key)));
        if (newEnvelope.data() == Internal.DeletedData.INSTANCE) {
            deltaPropagationSelector.delete(key);
        }
        return newEnvelope;
    }

    private ByteString getDigest(String key) {
        DataEntry entry = dataEntries.get(key);
        if (entry == null) {
            return Internal.NOT_FOUND_DIGEST;
        }
        if (Internal.LAZY_DIGEST.equals(entry.digest())) {
            DigestAndSize computed = digest(entry.envelope());
            payloadSizeAggregator.updatePayloadSize(key, computed.size());
            dataEntries.put(key, new DataEntry(entry.envelope(), computed.digest(), entry.usedTimestamp()));
            return computed.digest();
        }
        return entry.digest();
    }

    private record DigestAndSize(ByteString digest, int size) {
    }

    private DigestAndSize digest(Internal.DataEnvelope envelope) {
        if (envelope.data() == Internal.DeletedData.INSTANCE) {
            return new DigestAndSize(Internal.DELETED_DIGEST, 0);
        }
        byte[] bytes = envelopeSerializer.toBinary(envelope.withoutDeltaVersions());
        try {
            byte[] sha1 = MessageDigest.getInstance("SHA-1").digest(bytes);
            return new DigestAndSize(ByteString.copyFrom(sha1), bytes.length);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 algorithm unavailable", e);
        }
    }

    private Optional<Internal.DataEnvelope> getData(String key) {
        DataEntry entry = dataEntries.get(key);
        return entry == null ? Optional.empty() : Optional.of(entry.envelope());
    }

    private Duration getExpiryDuration(String key) {
        if (!expiryEnabled) {
            return Duration.ZERO;
        }
        Duration exact = settings.expiryKeys().get(key);
        if (exact != null) {
            return exact;
        }
        for (Map.Entry<String, Duration> e : expiryWildcards.entrySet()) {
            if (key.startsWith(e.getKey())) {
                return e.getValue();
            }
        }
        return Duration.ZERO;
    }

    private long getUsedTimestamp(String key) {
        if (!expiryEnabled) {
            return 0L;
        }
        DataEntry entry = dataEntries.get(key);
        return entry == null ? 0L : entry.usedTimestamp();
    }

    private boolean isExpired(String key, long timestamp, long now) {
        if (expiryEnabled && timestamp != 0L) {
            Duration expiryDuration = getExpiryDuration(key);
            return !Duration.ZERO.equals(expiryDuration) && timestamp <= now - expiryDuration.toMillis();
        }
        return false;
    }

    private void updateUsedTimestamp(String key, long timestamp) {
        if (expiryEnabled && timestamp != 0L) {
            DataEntry existing = dataEntries.get(key);
            if (existing != null && timestamp > existing.usedTimestamp()) {
                dataEntries.put(key, new DataEntry(existing.envelope(), existing.digest(), timestamp));
            }
        }
    }

    private long getDeltaSeqNr(String key, UniqueAddress fromNode) {
        DataEntry entry = dataEntries.get(key);
        return entry == null ? 0L : entry.envelope().deltaVersions().versionAt(fromNode);
    }

    private boolean isNodeRemoved(UniqueAddress node, Iterable<String> keys) {
        if (removedNodes.containsKey(node)) {
            return true;
        }
        for (String key : keys) {
            DataEntry entry = dataEntries.get(key);
            if (entry != null && entry.envelope().pruning().containsKey(node)) {
                return true;
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private void receiveFlushChanges() {
        if (!subscribers.isEmpty() || !wildcardSubscribers.isEmpty()) {
            for (String key : changed) {
                if (hasSubscriber(key)) {
                    notifySubscribers(key, getSubscribersSnapshot(key), true);
                }
            }
        }

        if (!newSubscribers.isEmpty()) {
            for (Map.Entry<String, Set<ActorRef>> entry : newSubscribers.entrySet()) {
                String key = entry.getKey();
                Set<ActorRef> subs = entry.getValue();
                if (isWildcard(key)) {
                    String prefix = dropWildcard(key);
                    for (String existingKey : dataEntries.keySet()) {
                        if (existingKey.startsWith(prefix)) {
                            notifySubscribers(existingKey, subs, false);
                        }
                    }
                    wildcardSubscribers.computeIfAbsent(prefix, ignored -> new HashSet<>()).addAll(subs);
                } else {
                    notifySubscribers(key, subs, false);
                    subscribers.computeIfAbsent(key, ignored -> new HashSet<>()).addAll(subs);
                }
            }
            newSubscribers.clear();
        }

        changed.clear();
    }

    @SuppressWarnings("unchecked")
    private void notifySubscribers(String keyId, Set<ActorRef> subs, boolean sendExpiredIfMissing) {
        if (subs.isEmpty()) {
            return;
        }
        Key<ReplicatedData> key = (Key<ReplicatedData>) subscriptionKeys.get(keyId);
        if (key == null) {
            for (Map.Entry<String, Key<?>> e : subscriptionKeys.entrySet()) {
                if (isWildcard(e.getKey()) && keyId.startsWith(dropWildcard(e.getKey()))) {
                    key = (Key<ReplicatedData>) e.getValue().withId(keyId);
                    break;
                }
            }
            if (key == null) {
                throw new IllegalStateException("Subscription notification of [" + keyId
                        + "], but no matching subscription key in ["
                        + String.join(", ", subscriptionKeys.keySet()) + "]");
            }
        }
        Optional<Internal.DataEnvelope> envOpt = getData(keyId);
        if (envOpt.isPresent()) {
            ReplicatedData data = envOpt.get().data();
            Object msg = data == Internal.DeletedData.INSTANCE ? new Deleted<>(key) : new Changed<>(key, data);
            for (ActorRef sub : subs) {
                sub.tell(msg, getSelf());
            }
        } else if (sendExpiredIfMissing) {
            Expired<ReplicatedData> msg = new Expired<>(key);
            for (ActorRef sub : subs) {
                sub.tell(msg, getSelf());
            }
        }
    }

    private void receiveDeltaPropagationTick() {
        Map<UniqueAddress, Internal.DeltaPropagation> propagations = deltaPropagationSelector.collectPropagations();
        for (Map.Entry<UniqueAddress, Internal.DeltaPropagation> entry : propagations.entrySet()) {
            Internal.DeltaPropagation dp = entry.getValue();
            if (!dp.deltas().isEmpty()) {
                replica(entry.getKey()).tell(dp, getSelf());
            }
        }
        if (deltaPropagationSelector.propagationCount() % deltaPropagationSelector.gossipIntervalDivisor() == 0) {
            deltaPropagationSelector.cleanupDeltaEntries();
        }
    }

    private void receiveDeltaPropagation(UniqueAddress fromNode, boolean reply, Map<String, Internal.Delta> deltas) {
        if (!settings.deltaCrdtEnabled()) {
            if (reply) {
                replyTo.tell(Internal.DeltaNack.INSTANCE, getSelf());
            }
            return;
        }
        try {
            if (log().isDebugEnabled()) {
                StringBuilder sb = new StringBuilder();
                for (Map.Entry<String, Internal.Delta> e : deltas.entrySet()) {
                    if (!sb.isEmpty()) {
                        sb.append(", ");
                    }
                    sb.append(e.getKey()).append(' ')
                            .append(e.getValue().fromSeqNr()).append('-').append(e.getValue().toSeqNr());
                }
                log().debug("Received DeltaPropagation from [{}], containing [{}].", fromNode.address(), sb.toString());
            }
            if (isNodeRemoved(fromNode, deltas.keySet())) {
                log().debug("Skipping DeltaPropagation from [{}] because that node has been removed",
                        fromNode.address());
                return;
            }
            for (Map.Entry<String, Internal.Delta> entry : deltas.entrySet()) {
                String key = entry.getKey();
                Internal.Delta delta = entry.getValue();
                Internal.DataEnvelope env = delta.dataEnvelope();
                if (delta.requiresCausalDeliveryOfDeltas()) {
                    long currentSeqNr = getDeltaSeqNr(key, fromNode);
                    if (currentSeqNr >= delta.toSeqNr()) {
                        log().debug(
                                "Skipping DeltaPropagation from [{}] for [{}] because toSeqNr [{}] already handled [{}]",
                                fromNode.address(), key, delta.toSeqNr(), currentSeqNr);
                        if (reply) {
                            replyTo.tell(Internal.WriteAck.INSTANCE, getSelf());
                        }
                    } else if (delta.fromSeqNr() > currentSeqNr + 1) {
                        log().debug(
                                "Skipping DeltaPropagation from [{}] for [{}] because missing deltas between [{}-{}]",
                                fromNode.address(), key, currentSeqNr + 1, delta.fromSeqNr() - 1);
                        if (reply) {
                            replyTo.tell(Internal.DeltaNack.INSTANCE, getSelf());
                        }
                    } else {
                        log().debug(
                                "Applying DeltaPropagation from [{}] for [{}] with sequence numbers [{}], current was [{}]",
                                fromNode.address(), key, delta.fromSeqNr() + "-" + delta.toSeqNr(), currentSeqNr);
                        Internal.DataEnvelope stamped = new Internal.DataEnvelope(
                                env.data(), env.pruning(), VersionVector.create(fromNode, delta.toSeqNr()));
                        writeAndStore(key, stamped, reply);
                    }
                } else {
                    writeAndStore(key, env, reply);
                }
            }
        } catch (Throwable t) {
            if (!io.github.espen7.tapio.util.NonFatal.apply(t)) {
                io.github.espen7.tapio.actor.ActorCell.throwUnchecked(t);
            }
            log().warning("Couldn't process DeltaPropagation from [{}] due to {}", fromNode, t);
        }
    }

    private void receiveGossipTick() {
        cleanupExpired();
        if (fullStateGossipEnabled) {
            List<UniqueAddress> candidates = new ArrayList<>(allNodes());
            if (!candidates.isEmpty()) {
                UniqueAddress target = candidates.get(ThreadLocalRandom.current().nextInt(candidates.size()));
                gossipTo(target);
            }
        }
    }

    private void gossipTo(UniqueAddress address) {
        ActorSelection to = replica(address);
        Optional<Long> toSystemUid = Optional.of(address.longUid());
        int maxDelta = settings.maxDeltaElements();
        if (dataEntries.size() <= maxDelta) {
            Map<String, Internal.DigestEntry> digests = new HashMap<>(dataEntries.size());
            for (String key : new ArrayList<>(dataEntries.keySet())) {
                ByteString dig = getDigest(key);
                long usedTs = dataEntries.get(key).usedTimestamp();
                digests.put(key, new Internal.DigestEntry(dig, usedTs));
            }
            to.tell(new Internal.Status(digests, 0, 1, toSystemUid, selfFromSystemUid), getSelf());
        } else {
            int totChunks = dataEntries.size() / maxDelta;
            int maxLoop = Math.min(totChunks, 10);
            for (int i = 1; i <= maxLoop; i++) {
                if (totChunks == statusTotChunks) {
                    statusCount += 1L;
                } else {
                    statusCount = ThreadLocalRandom.current().nextInt(0, totChunks);
                    statusTotChunks = totChunks;
                }
                int chunk = (int) (statusCount % totChunks);
                Map<String, Internal.DigestEntry> digests = new HashMap<>();
                for (String key : new ArrayList<>(dataEntries.keySet())) {
                    if (Math.abs(key.hashCode() % totChunks) == chunk) {
                        ByteString dig = getDigest(key);
                        long usedTs = dataEntries.get(key).usedTimestamp();
                        digests.put(key, new Internal.DigestEntry(dig, usedTs));
                    }
                }
                to.tell(new Internal.Status(digests, chunk, totChunks, toSystemUid, selfFromSystemUid), getSelf());
            }
        }
    }

    private ActorSelection replica(UniqueAddress node) {
        return getContext().actorSelection(getSelf().path().toStringWithAddress(node.address()));
    }

    private void receiveStatus(
            Map<String, Internal.DigestEntry> otherDigests,
            int chunk,
            int totChunks,
            Optional<Long> fromSystemUid) {
        if (totChunks < 1 || chunk < 0 || chunk >= totChunks) {
            log().warning(
                    "Ignoring gossip status from [{}] with malformed chunk [{}] of [{}].",
                    replyTo.path().address(),
                    chunk,
                    totChunks);
            return;
        }
        receiveWellFormedStatus(otherDigests, chunk, totChunks, fromSystemUid);
    }

    private void receiveWellFormedStatus(
            Map<String, Internal.DigestEntry> otherDigests,
            int chunk,
            int totChunks,
            Optional<Long> fromSystemUid) {
        if (log().isDebugEnabled()) {
            log().debug(
                    "Received gossip status from [{}], chunk [{}] of [{}] containing [{}].",
                    replyTo.path().address(),
                    chunk + 1,
                    totChunks,
                    String.join(", ", otherDigests.keySet()));
        }

        if (expiryEnabled) {
            for (Map.Entry<String, Internal.DigestEntry> e : otherDigests.entrySet()) {
                updateUsedTimestamp(e.getKey(), e.getValue().usedTimestamp());
            }
        }

        List<String> otherDifferentKeys = new ArrayList<>();
        for (Map.Entry<String, Internal.DigestEntry> e : otherDigests.entrySet()) {
            String key = e.getKey();
            ByteString localDig = getDigest(key);
            if (!Internal.NOT_FOUND_DIGEST.equals(localDig) && !localDig.equals(e.getValue().digest())) {
                otherDifferentKeys.add(key);
            }
        }

        Set<String> otherKeys = otherDigests.keySet();
        Set<String> myKeys;
        if (totChunks == 1) {
            myKeys = new HashSet<>(dataEntries.keySet());
        } else {
            myKeys = new HashSet<>();
            for (String key : dataEntries.keySet()) {
                if (Math.abs(key.hashCode() % totChunks) == chunk) {
                    myKeys.add(key);
                }
            }
        }

        List<String> keysToSend = new ArrayList<>(otherDifferentKeys);
        long now = expiryEnabled ? System.currentTimeMillis() : 0L;
        for (String key : myKeys) {
            if (!otherKeys.contains(key)) {
                if (!expiryEnabled || !isExpired(key, getUsedTimestamp(key), now)) {
                    keysToSend.add(key);
                }
            }
        }
        int limit = settings.maxDeltaElements();
        if (keysToSend.size() > limit) {
            keysToSend = keysToSend.subList(0, limit);
        }

        if (!keysToSend.isEmpty()) {
            if (log().isDebugEnabled()) {
                log().debug("Sending gossip to [{}], containing [{}]",
                        replyTo.path().address(), String.join(", ", keysToSend));
            }
            boolean sendBack = !otherDifferentKeys.isEmpty();
            for (Internal.Gossip g : createGossipMessages(keysToSend, sendBack, fromSystemUid)) {
                replyTo.tell(g, getSelf());
            }
        }

        Map<String, Internal.DigestEntry> missingDigests = new HashMap<>();
        for (String k : otherKeys) {
            if (!myKeys.contains(k)) {
                missingDigests.put(k, new Internal.DigestEntry(Internal.NOT_FOUND_DIGEST, 0L));
            }
        }
        if (!missingDigests.isEmpty()) {
            if (log().isDebugEnabled()) {
                log().debug("Sending gossip status to [{}], requesting missing [{}]",
                        replyTo.path().address(), String.join(", ", missingDigests.keySet()));
            }
            Internal.Status replyStatus = new Internal.Status(
                    missingDigests, chunk, totChunks, fromSystemUid, selfFromSystemUid);
            replyTo.tell(replyStatus, getSelf());
        }
    }

    private List<Internal.Gossip> createGossipMessages(
            Iterable<String> keys,
            boolean sendBack,
            Optional<Long> fromSystemUid) {
        int maxMessageSize = payloadSizeAggregator.maxFrameSize() - 128;
        List<Internal.Gossip> messages = new ArrayList<>();
        Map<String, Internal.GossipEntry> collectedEntries = new HashMap<>();
        int sum = 0;
        int keyCount = 0;

        for (String key : keys) {
            keyCount++;
            int keySize = key.length() + 4;
            int dataSize = payloadSizeAggregator.getMaxSize(key);
            if (dataSize == 0) {
                getDigest(key);
                dataSize = payloadSizeAggregator.getMaxSize(key);
            }
            Optional<Internal.DataEnvelope> envOpt = getData(key);
            if (envOpt.isEmpty()) {
                continue;
            }
            Internal.DataEnvelope dataEnvelope = envOpt.get();
            int envelopeSize = 100 + dataEnvelope.estimatedSizeWithoutData();
            int entrySize = keySize + dataSize + envelopeSize;
            Internal.GossipEntry entry = new Internal.GossipEntry(dataEnvelope, getUsedTimestamp(key));

            if (sum + entrySize <= maxMessageSize) {
                collectedEntries.put(key, entry);
                sum += entrySize;
            } else {
                if (!collectedEntries.isEmpty()) {
                    messages.add(new Internal.Gossip(
                            Map.copyOf(collectedEntries), sendBack, fromSystemUid, selfFromSystemUid));
                    collectedEntries.clear();
                }
                collectedEntries.put(key, entry);
                sum = entrySize;
            }
        }
        if (!collectedEntries.isEmpty()) {
            messages.add(new Internal.Gossip(
                    Map.copyOf(collectedEntries), sendBack, fromSystemUid, selfFromSystemUid));
        }
        log().debug("Created [{}] Gossip messages from [{}] data entries.", messages.size(), keyCount);
        return messages;
    }

    private void receiveGossip(
            Map<String, Internal.GossipEntry> updatedData,
            boolean sendBack,
            Optional<Long> fromSystemUid) {
        if (log().isDebugEnabled()) {
            log().debug("Received gossip from [{}], containing [{}].",
                    replyTo.path().address(), String.join(", ", updatedData.keySet()));
        }
        Set<String> replyKeys = new HashSet<>();
        long now = expiryEnabled ? System.currentTimeMillis() : 0L;
        for (Map.Entry<String, Internal.GossipEntry> e : updatedData.entrySet()) {
            String key = e.getKey();
            Internal.GossipEntry ge = e.getValue();
            if (!isExpired(key, ge.usedTimestamp(), now)) {
                boolean hadData = dataEntries.containsKey(key);
                writeAndStore(key, ge.envelope(), false);
                updateUsedTimestamp(key, ge.usedTimestamp());
                if (sendBack) {
                    Optional<Internal.DataEnvelope> d = getData(key);
                    if (d.isPresent() && (hadData || !d.get().pruning().isEmpty())) {
                        replyKeys.add(key);
                    }
                }
            }
        }
        if (sendBack && !replyKeys.isEmpty()) {
            for (Internal.Gossip g : createGossipMessages(replyKeys, false, fromSystemUid)) {
                replyTo.tell(g, getSelf());
            }
        }
    }

    private void receiveSubscribe(Subscribe<ReplicatedData> s) {
        String keyId = s.key().id();
        newSubscribers.computeIfAbsent(keyId, ignored -> new HashSet<>()).add(s.subscriber());
        subscriptionKeys.putIfAbsent(keyId, s.key());
        getContext().watch(s.subscriber());
    }

    private void cleanupExpired() {
        if (!expiryEnabled) {
            return;
        }
        long now = System.currentTimeMillis();
        currentUsedTimestamp = now;
        List<String> expiredKeys = new ArrayList<>();
        for (Map.Entry<String, DataEntry> e : dataEntries.entrySet()) {
            long usedTs = e.getValue().usedTimestamp();
            if (usedTs != 0L) {
                Duration expiryDuration = getExpiryDuration(e.getKey());
                if (!Duration.ZERO.equals(expiryDuration) && usedTs <= now - expiryDuration.toMillis()) {
                    expiredKeys.add(e.getKey());
                }
            }
        }
        if (!expiredKeys.isEmpty()) {
            if (log().isDebugEnabled()) {
                log().debug("Removing expired keys [{}]", String.join(", ", expiredKeys));
            }
            for (String key : expiredKeys) {
                deltaPropagationSelector.delete(key);
                payloadSizeAggregator.remove(key);
                changed.add(key);
                dataEntries.remove(key);
            }
        }
    }

    private void receiveUnsubscribe(Unsubscribe<ReplicatedData> u) {
        String keyId = u.key().id();
        if (isWildcard(keyId)) {
            removeBinding(wildcardSubscribers, dropWildcard(keyId), u.subscriber());
        } else {
            removeBinding(subscribers, keyId, u.subscriber());
        }
        removeBinding(newSubscribers, keyId, u.subscriber());
        if (!hasSubscriber(u.subscriber())) {
            getContext().unwatch(u.subscriber());
        }
        if (!hasSubscriber(keyId) && !newSubscribers.containsKey(keyId)) {
            subscriptionKeys.remove(keyId);
        }
    }

    private static void removeBinding(Map<String, Set<ActorRef>> map, String key, ActorRef subscriber) {
        Set<ActorRef> set = map.get(key);
        if (set != null) {
            set.remove(subscriber);
            if (set.isEmpty()) {
                map.remove(key);
            }
        }
    }

    private boolean hasSubscriber(ActorRef subscriber) {
        for (Set<ActorRef> set : subscribers.values()) {
            if (set.contains(subscriber)) {
                return true;
            }
        }
        for (Set<ActorRef> set : wildcardSubscribers.values()) {
            if (set.contains(subscriber)) {
                return true;
            }
        }
        for (Set<ActorRef> set : newSubscribers.values()) {
            if (set.contains(subscriber)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasSubscriber(String keyId) {
        if (subscribers.containsKey(keyId)) {
            return true;
        }
        for (String prefix : wildcardSubscribers.keySet()) {
            if (keyId.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    private Set<ActorRef> getSubscribersSnapshot(String keyId) {
        Set<ActorRef> result = new HashSet<>();
        Set<ActorRef> exact = subscribers.get(keyId);
        if (exact != null) {
            result.addAll(exact);
        }
        for (Map.Entry<String, Set<ActorRef>> entry : wildcardSubscribers.entrySet()) {
            if (keyId.startsWith(entry.getKey())) {
                result.addAll(entry.getValue());
            }
        }
        return result;
    }

    private static boolean isWildcard(String keyId) {
        return keyId.endsWith("*");
    }

    private static String dropWildcard(String keyId) {
        return keyId.substring(0, keyId.length() - 1);
    }

    private void receiveTerminated(ActorRef ref) {
        List<String> removedExact = removeRefFromMap(subscribers, ref);
        removeRefFromMap(wildcardSubscribers, ref);
        List<String> removedNew = removeRefFromMap(newSubscribers, ref);
        for (String key : removedExact) {
            if (!hasSubscriber(key) && !newSubscribers.containsKey(key)) {
                subscriptionKeys.remove(key);
            }
        }
        for (String key : removedNew) {
            if (!hasSubscriber(key) && !newSubscribers.containsKey(key)) {
                subscriptionKeys.remove(key);
            }
        }
    }

    private static List<String> removeRefFromMap(Map<String, Set<ActorRef>> map, ActorRef ref) {
        List<String> affected = new ArrayList<>();
        List<String> keys = new ArrayList<>(map.keySet());
        for (String key : keys) {
            Set<ActorRef> set = map.get(key);
            if (set != null && set.remove(ref)) {
                affected.add(key);
                if (set.isEmpty()) {
                    map.remove(key);
                }
            }
        }
        return affected;
    }

    private void receiveMemberEvent(ClusterEvent.MemberEvent event) {
        if (event instanceof ClusterEvent.MemberRemoved removed) {
            receiveMemberRemoved(removed.member());
            return;
        }
        Member m = event.member();
        if (matchingRole(m) && !m.address().equals(selfAddress)) {
            knownSenderNodes.add(m.uniqueAddress());
        }
        if (event instanceof ClusterEvent.MemberJoined) {
            receiveMemberJoining(m);
        } else if (event instanceof ClusterEvent.MemberWeaklyUp) {
            receiveMemberWeaklyUp(m);
        } else if (event instanceof ClusterEvent.MemberUp) {
            receiveMemberUp(m);
        } else if (event instanceof ClusterEvent.MemberExited) {
            receiveMemberExiting(m);
        } else {
            receiveOtherMemberEvent(m);
        }
    }

    private void receiveMemberJoining(Member m) {
        if (matchingRole(m) && !m.address().equals(selfAddress)) {
            joiningNodes.add(m.uniqueAddress());
        }
    }

    private void receiveMemberWeaklyUp(Member m) {
        if (matchingRole(m) && !m.address().equals(selfAddress)) {
            weaklyUpNodes.add(m.uniqueAddress());
            joiningNodes.remove(m.uniqueAddress());
        }
    }

    private void receiveMemberUp(Member m) {
        if (matchingRole(m)) {
            leader.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
            leader.add(m);
            if (!m.address().equals(selfAddress)) {
                nodes.add(m.uniqueAddress());
                weaklyUpNodes.remove(m.uniqueAddress());
                joiningNodes.remove(m.uniqueAddress());
                if (settings.preferOldest()) {
                    membersByAge.add(m);
                }
            }
        }
    }

    private void receiveMemberExiting(Member m) {
        if (matchingRole(m) && !m.address().equals(selfAddress)) {
            exitingNodes.add(m.uniqueAddress());
        }
    }

    private void receiveMemberRemoved(Member m) {
        if (m.address().equals(selfAddress)) {
            getContext().stop(getSelf());
        } else if (matchingRole(m)) {
            log().debug("adding removed node [{}] from MemberRemoved", m.uniqueAddress());
            leader.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
            nodes.remove(m.uniqueAddress());
            weaklyUpNodes.remove(m.uniqueAddress());
            joiningNodes.remove(m.uniqueAddress());
            exitingNodes.remove(m.uniqueAddress());
            knownSenderNodes.remove(m.uniqueAddress());
            removedNodes.put(m.uniqueAddress(), allReachableClockTime);
            unreachable.remove(m.uniqueAddress());
            if (settings.preferOldest()) {
                membersByAge.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
            }
            deltaPropagationSelector.cleanupRemovedNode(m.uniqueAddress());
        }
    }

    private void receiveOtherMemberEvent(Member m) {
        if (matchingRole(m)) {
            leader.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
            leader.add(m);
        }
    }

    private void receiveUnreachable(Member m) {
        if (matchingRole(m)) {
            unreachable.add(m.uniqueAddress());
        }
    }

    private void receiveReachable(Member m) {
        if (matchingRole(m)) {
            unreachable.remove(m.uniqueAddress());
        }
    }

    private void receiveClockTick() {
        long now = System.nanoTime();
        if (unreachable.isEmpty()) {
            allReachableClockTime += (now - previousClockTime);
        }
        previousClockTime = now;
    }

    private void receiveRemovedNodePruningTick() {
        if (unreachable.isEmpty()) {
            if (isLeader()) {
                collectRemovedNodes();
                initRemovedNodePruning();
            }
            performRemovedNodePruning();
            deleteObsoletePruningPerformed();
        }
    }

    private void collectRemovedNodes() {
        Set<UniqueAddress> knownNodes = new HashSet<>(allNodes());
        knownNodes.addAll(removedNodes.keySet());
        Set<UniqueAddress> newRemoved = new HashSet<>();
        for (DataEntry entry : dataEntries.values()) {
            if (entry.envelope().data() instanceof RemovedNodePruning rnp) {
                for (UniqueAddress n : rnp.modifiedByNodes()) {
                    if (!n.equals(selfUniqueAddress) && !knownNodes.contains(n)) {
                        newRemoved.add(n);
                    }
                }
            }
        }
        for (UniqueAddress n : newRemoved) {
            log().debug("Adding removed node [{}] from data", n);
            removedNodes.put(n, allReachableClockTime);
        }
    }

    private void initRemovedNodePruning() {
        Set<UniqueAddress> removedSet = new HashSet<>();
        for (Map.Entry<UniqueAddress, Long> e : removedNodes.entrySet()) {
            if ((allReachableClockTime - e.getValue()) > maxPruningDisseminationNanos) {
                removedSet.add(e.getKey());
            }
        }
        if (removedSet.isEmpty()) {
            return;
        }
        List<String> keys = new ArrayList<>(dataEntries.keySet());
        for (String key : keys) {
            Internal.DataEnvelope envelope = dataEntries.get(key).envelope();
            for (UniqueAddress removed : removedSet) {
                if (envelope.needPruningFrom(removed) && envelope.data() instanceof RemovedNodePruning) {
                    PruningState ps = envelope.pruning().get(removed);
                    if (ps == null
                            || (ps instanceof PruningState.PruningInitialized init
                                    && !init.owner().equals(selfUniqueAddress))) {
                        Internal.DataEnvelope newEnvelope = envelope.initRemovedNodePruning(removed, selfUniqueAddress);
                        log().debug("Initiated pruning of [{}] for data key [{}] to [{}]",
                                removed, key, selfUniqueAddress);
                        envelope = setData(key, newEnvelope);
                    }
                }
            }
        }
    }

    private void performRemovedNodePruning() {
        TreeSet<UniqueAddress> all = allNodes();
        PruningState.PruningPerformed pruningPerformed = new PruningState.PruningPerformed(
                System.currentTimeMillis() + settings.pruningMarkerTimeToLive().toMillis());
        List<String> keys = new ArrayList<>(dataEntries.keySet());
        for (String key : keys) {
            Internal.DataEnvelope envelope = dataEntries.get(key).envelope();
            if (!(envelope.data() instanceof RemovedNodePruning)) {
                continue;
            }
            for (Map.Entry<UniqueAddress, PruningState> pe : new ArrayList<>(envelope.pruning().entrySet())) {
                if (pe.getValue() instanceof PruningState.PruningInitialized init
                        && init.owner().equals(selfUniqueAddress)
                        && allNodesSaw(all, init.seen())) {
                    Internal.DataEnvelope newEnvelope = envelope.prune(pe.getKey(), pruningPerformed);
                    log().debug("Perform pruning of [{}] from [{}] to [{}]", key, pe.getKey(), selfUniqueAddress);
                    envelope = setData(key, newEnvelope);
                }
            }
        }
    }

    private static boolean allNodesSaw(Set<UniqueAddress> all, Set<Address> seen) {
        if (all.isEmpty()) {
            return true;
        }
        for (UniqueAddress n : all) {
            if (!seen.contains(n.address())) {
                return false;
            }
        }
        return true;
    }

    private void deleteObsoletePruningPerformed() {
        long currentTime = System.currentTimeMillis();
        List<String> keys = new ArrayList<>(dataEntries.keySet());
        for (String key : keys) {
            Internal.DataEnvelope envelope = dataEntries.get(key).envelope();
            if (!(envelope.data() instanceof RemovedNodePruning)) {
                continue;
            }
            Map<UniqueAddress, PruningState> nextPruning = new HashMap<>(envelope.pruning());
            boolean modified = false;
            for (Map.Entry<UniqueAddress, PruningState> pe : envelope.pruning().entrySet()) {
                if (pe.getValue() instanceof PruningState.PruningPerformed pp && pp.isObsolete(currentTime)) {
                    log().debug("Removing obsolete pruning marker for [{}] in [{}]", pe.getKey(), key);
                    removedNodes.remove(pe.getKey());
                    nextPruning.remove(pe.getKey());
                    modified = true;
                }
            }
            if (modified) {
                setData(key, new Internal.DataEnvelope(
                        envelope.data(), nextPruning, envelope.deltaVersions()));
            }
        }
    }

    private void receiveGetReplicaCount() {
        replyTo.tell(new ReplicaCount(nodes.size() + 1), getSelf());
    }
}
