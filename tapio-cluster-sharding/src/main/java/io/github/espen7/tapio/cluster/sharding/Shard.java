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
package io.github.espen7.tapio.cluster.sharding;

import com.typesafe.config.Config;
import io.github.espen7.tapio.actor.AbstractLoggingActorWithTimers;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.Dropped;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.StashSupport;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.annotation.InternalStableApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.sharding.internal.EntityPassivationStrategy;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntitiesStore;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntityStarterManager;
import io.github.espen7.tapio.coordination.lease.Lease;
import io.github.espen7.tapio.coordination.lease.LeaseProvider;
import io.github.espen7.tapio.coordination.lease.LeaseUsageSettings;
import io.github.espen7.tapio.dispatch.DequeBasedMessageQueueSemantics;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.event.LoggingAdapter;
import io.github.espen7.tapio.util.MessageBuffer;
import io.github.espen7.tapio.util.MessageBufferMap;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * INTERNAL STABLE API：管理单个分片内所有实体 Actor 生命周期的容器 Actor，包含租约持有与内部 Stash 状态机。
 */
@InternalStableApi
public final class Shard extends AbstractLoggingActorWithTimers
        implements RequiresMessageQueue<DequeBasedMessageQueueSemantics> {

    /**
     * INTERNAL API：记住实体内部控制命令基接口。
     */
    @InternalApi
    public sealed interface RememberEntityCommand
            permits RestartTerminatedEntity, EntitiesMovedToOtherShard {
    }

    /**
     * 当启用记住实体且实体未通过 {@code Passivate} 意外停止时，经过退避间隔后重启实体的内部命令。
     */
    public record RestartTerminatedEntity(String entity) implements RememberEntityCommand {
    }

    /**
     * 当分片 ID 提取器变更导致已记住实体迁移至其他分片时，清理本地 {@code RememberedButNotCreated} 条目的通知。
     */
    public record EntitiesMovedToOtherShard(Set<String> ids) implements RememberEntityCommand {
        public EntitiesMovedToOtherShard {
            ids = Set.copyOf(Objects.requireNonNull(ids, "ids"));
        }
    }

    /** 分片状态查询标记接口。 */
    public sealed interface ShardQuery permits GetCurrentShardState, GetShardStats {
    }

    /** 查询当前分片状态消息。 */
    public enum GetCurrentShardState implements ShardQuery {
        INSTANCE
    }

    /** 分片当前状态响应。 */
    public record CurrentShardState(String shardId, Set<String> entityIds) {
        public CurrentShardState {
            entityIds = Set.copyOf(Objects.requireNonNull(entityIds, "entityIds"));
        }
    }

    /** 查询分片统计消息。 */
    public enum GetShardStats implements ShardQuery, ClusterShardingSerializable {
        INSTANCE
    }

    /** 分片统计响应。 */
    public record ShardStats(String shardId, int entityCount) implements ClusterShardingSerializable {
    }

    /** 租约获取异步结果消息。 */
    public record LeaseAcquireResult(boolean acquired, Optional<Throwable> reason)
            implements DeadLetterSuppression {
    }

    private enum LeaseReleaseCompleted implements DeadLetterSuppression {
        INSTANCE
    }

    private enum LeaseCleanupTimeout implements DeadLetterSuppression {
        INSTANCE
    }

    private static final String LEASE_CLEANUP_TIMEOUT_KEY = "lease-cleanup-timeout";

    /** 租约丢失通知消息。 */
    public record LeaseLost(Optional<Throwable> reason) implements DeadLetterSuppression {
    }

    /** 租约重试定时触发消息。 */
    public enum LeaseRetry implements DeadLetterSuppression {
        INSTANCE
    }

    private static final String LEASE_RETRY_TIMER = "lease-retry";

    /** 空闲钝化周期检查消息。 */
    public enum PassivateIntervalTick implements NoSerializationVerificationNeeded {
        INSTANCE
    }

    private record EntityTerminated(ActorRef ref) {
    }

    private record PassivationStopTimeout(String entityId) implements NoSerializationVerificationNeeded {
    }

    private record PassivationStopTimeoutForEntity(String entityId, ActorRef ref)
            implements NoSerializationVerificationNeeded {
    }

    static Optional<Duration> parsePassivationStopTimeout(Config config, String path) {
        String raw = config.getString(path).trim().toLowerCase(Locale.ROOT);
        if ("off".equals(raw) || "none".equals(raw)) {
            return Optional.empty();
        }
        Duration timeout = config.getDuration(path);
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException(
                    "'" + path + "' must be greater than zero, or 'off'/'none' to disable (was [" + timeout + "])");
        }
        return Optional.of(timeout);
    }

    private record RememberEntityStoreCrashed(ActorRef store) {
    }

    private static final String REMEMBER_ENTITY_TIMEOUT_KEY = "RememberEntityTimeout";

    /** 记住实体存储操作超时消息。 */
    public record RememberEntityTimeout(Object operation) {
    }

    /**
     * 分片内单个实体的内部状态机基接口。
     */
    public sealed interface EntityState
            permits NoState, RememberedButNotCreated, RememberingStart, RememberingStop, WithRef, WaitingForRestart {

        /**
         * 校验并转换至目标实体状态。
         *
         * @param newState 目标状态
         * @param entities 所属实体集合容器
         * @return 转换后的状态
         */
        EntityState transition(EntityState newState, Entities entities);

        /**
         * 处理非法状态转换，按配置抛出异常或记录错误日志后放行。
         */
        default EntityState invalidTransition(EntityState to, Entities entities) {
            IllegalArgumentException exception = new IllegalArgumentException(
                    "Transition from " + this + " to " + to + " not allowed, remember entities: "
                            + entities.rememberingEntities());
            if (entities.failOnIllegalTransition()) {
                throw exception;
            } else {
                entities.log().error(exception, "Ignoring illegal state transition in shard");
                return to;
            }
        }
    }

    /** 空状态哨兵，用于避免空值并校验状态迁移合法性。 */
    public enum NoState implements EntityState {
        INSTANCE;

        @Override
        public EntityState transition(EntityState newState, Entities entities) {
            if (newState == RememberedButNotCreated.INSTANCE && entities.rememberingEntities()) {
                return RememberedButNotCreated.INSTANCE;
            } else if (newState instanceof RememberingStart rs) {
                return rs;
            } else if (newState instanceof Active a && !entities.rememberingEntities()) {
                return a;
            } else {
                return invalidTransition(newState, entities);
            }
        }
    }

    /** 已从记住实体存储加载但尚未在本分片实际创建 Actor 的状态。 */
    public enum RememberedButNotCreated implements EntityState {
        INSTANCE;

        @Override
        public EntityState transition(EntityState newState, Entities entities) {
            if (newState instanceof Active a) {
                return a;
            } else if (newState == RememberingStop.INSTANCE) {
                return RememberingStop.INSTANCE;
            } else {
                return invalidTransition(newState, entities);
            }
        }
    }

    /** 正在将实体启动写入记住实体存储或等待下一批次写入的状态。 */
    public record RememberingStart(Set<ActorRef> ackTo) implements EntityState {

        /** 无确认接收方的共享空实例。 */
        public static final RememberingStart EMPTY = new RememberingStart(Set.of());

        public RememberingStart {
            ackTo = Set.copyOf(Objects.requireNonNull(ackTo, "ackTo"));
        }

        /** 根据可选确认接收方构造 {@link RememberingStart}。 */
        public static RememberingStart of(Optional<ActorRef> ackTo) {
            return ackTo.map(ref -> new RememberingStart(Set.of(ref))).orElse(EMPTY);
        }

        @Override
        public EntityState transition(EntityState newState, Entities entities) {
            if (newState instanceof Active a) {
                return a;
            } else if (newState instanceof RememberingStart r) {
                if (ackTo.isEmpty()) {
                    if (r.ackTo.isEmpty()) {
                        return EMPTY;
                    } else {
                        return r;
                    }
                } else {
                    if (r.ackTo.isEmpty()) {
                        return this;
                    } else {
                        Set<ActorRef> merged = new HashSet<>(ackTo);
                        merged.addAll(r.ackTo);
                        return new RememberingStart(merged);
                    }
                }
            } else {
                return invalidTransition(newState, entities);
            }
        }
    }

    /** 正在将实体停止写入记住实体存储或等待下一批次写入的状态。 */
    public enum RememberingStop implements EntityState {
        INSTANCE;

        @Override
        public EntityState transition(EntityState newState, Entities entities) {
            if (newState == NoState.INSTANCE) {
                return NoState.INSTANCE;
            } else {
                return invalidTransition(newState, entities);
            }
        }
    }

    /** 持有活动实体 {@link ActorRef} 的状态基接口。 */
    public sealed interface WithRef extends EntityState permits Active, Passivating {
        ActorRef ref();
    }

    /** 实体正常运行状态。 */
    public record Active(ActorRef ref) implements WithRef {
        @Override
        public EntityState transition(EntityState newState, Entities entities) {
            if (newState instanceof Passivating p) {
                return p;
            } else if (newState == WaitingForRestart.INSTANCE) {
                return WaitingForRestart.INSTANCE;
            } else if (newState == NoState.INSTANCE && !entities.rememberingEntities()) {
                return NoState.INSTANCE;
            } else {
                return invalidTransition(newState, entities);
            }
        }
    }

    /** 实体钝化中状态，已发送停止消息并等待终止。 */
    public record Passivating(ActorRef ref) implements WithRef {
        @Override
        public EntityState transition(EntityState newState, Entities entities) {
            if (newState == RememberingStop.INSTANCE) {
                return RememberingStop.INSTANCE;
            } else if (newState == NoState.INSTANCE && !entities.rememberingEntities()) {
                return NoState.INSTANCE;
            } else {
                return invalidTransition(newState, entities);
            }
        }
    }

    /** 已记住实体意外停止后等待退避重启的状态。 */
    public enum WaitingForRestart implements EntityState {
        INSTANCE;

        @Override
        public EntityState transition(EntityState newState, Entities entities) {
            if (newState instanceof RememberingStart rs) {
                return rs;
            } else if (newState instanceof Active a) {
                return a;
            } else {
                return invalidTransition(newState, entities);
            }
        }
    }

    private record PendingRememberEntities(Map<String, RememberingStart> starts, Set<String> stops) {
        static final PendingRememberEntities EMPTY = new PendingRememberEntities(Map.of(), Set.of());
    }

    /**
     * 分片内所有实体的状态跟踪表。
     */
    public static final class Entities {
        private final LoggingAdapter log;
        private final boolean rememberingEntities;
        private final boolean verboseDebug;
        private final boolean failOnIllegalTransition;

        private final Map<String, EntityState> entities = new HashMap<>();
        private final Map<ActorRef, String> byRef = new HashMap<>();
        private final Set<String> remembering = new HashSet<>();

        public Entities(
                LoggingAdapter log,
                boolean rememberingEntities,
                boolean verboseDebug,
                boolean failOnIllegalTransition) {
            this.log = log;
            this.rememberingEntities = rememberingEntities;
            this.verboseDebug = verboseDebug;
            this.failOnIllegalTransition = failOnIllegalTransition;
        }

        public LoggingAdapter log() {
            return log;
        }

        public boolean rememberingEntities() {
            return rememberingEntities;
        }

        public boolean failOnIllegalTransition() {
            return failOnIllegalTransition;
        }

        public void alreadyRemembered(Set<String> set) {
            for (String entityId : set) {
                EntityState state = entityState(entityId).transition(RememberedButNotCreated.INSTANCE, this);
                entities.put(entityId, state);
            }
        }

        public void rememberingStart(String entityId, Optional<ActorRef> ackTo) {
            RememberingStart newState = RememberingStart.of(ackTo);
            EntityState state = entityState(entityId).transition(newState, this);
            entities.put(entityId, state);
            if (rememberingEntities) {
                remembering.add(entityId);
            }
        }

        public void rememberingStop(String entityId) {
            EntityState state = entityState(entityId);
            removeRefIfThereIsOne(state);
            entities.put(entityId, state.transition(RememberingStop.INSTANCE, this));
            if (rememberingEntities) {
                remembering.add(entityId);
            }
        }

        public void waitingForRestart(String id) {
            EntityState raw = entities.get(id);
            EntityState state;
            if (raw instanceof WithRef wr) {
                byRef.remove(wr.ref());
                state = wr;
            } else if (raw == null) {
                state = NoState.INSTANCE;
            } else {
                state = raw;
            }
            entities.put(id, state.transition(WaitingForRestart.INSTANCE, this));
        }

        public void removeEntity(String entityId) {
            EntityState state = entityState(entityId);
            state.transition(NoState.INSTANCE, this);
            removeRefIfThereIsOne(state);
            entities.remove(entityId);
            if (rememberingEntities) {
                remembering.remove(entityId);
            }
        }

        public void addEntity(String entityId, ActorRef ref) {
            EntityState state = entityState(entityId).transition(new Active(ref), this);
            entities.put(entityId, state);
            byRef.put(ref, entityId);
            if (rememberingEntities) {
                remembering.remove(entityId);
            }
        }

        public Optional<ActorRef> entity(String entityId) {
            EntityState state = entities.get(entityId);
            if (state instanceof WithRef wr) {
                return Optional.of(wr.ref());
            }
            return Optional.empty();
        }

        public EntityState entityState(String id) {
            EntityState state = entities.get(id);
            return state == null ? NoState.INSTANCE : state;
        }

        public Optional<String> entityId(ActorRef ref) {
            return Optional.ofNullable(byRef.get(ref));
        }

        public boolean isPassivating(String id) {
            return entities.get(id) instanceof Passivating;
        }

        public void entityPassivating(String entityId) {
            if (verboseDebug) {
                log.debug("[{}] passivating", entityId);
            }
            EntityState raw = entities.get(entityId);
            if (raw instanceof WithRef wf) {
                EntityState state = entityState(entityId).transition(new Passivating(wf.ref()), this);
                entities.put(entityId, state);
            } else {
                throw new IllegalStateException(
                        "Tried to passivate entity without an actor ref " + entityId + ". Current state " + raw);
            }
        }

        private void removeRefIfThereIsOne(EntityState state) {
            if (state instanceof WithRef wr) {
                byRef.remove(wr.ref());
            }
        }

        public Set<ActorRef> activeEntities() {
            return Set.copyOf(byRef.keySet());
        }

        public int nrActiveEntities() {
            return byRef.size();
        }

        public Set<String> activeEntityIds() {
            return Set.copyOf(byRef.values());
        }

        PendingRememberEntities pendingRememberEntities() {
            if (remembering.isEmpty()) {
                return PendingRememberEntities.EMPTY;
            }
            Map<String, RememberingStart> starts = new HashMap<>();
            Set<String> stops = new HashSet<>();
            for (String entityId : remembering) {
                EntityState state = entityState(entityId);
                switch (state) {
                    case RememberingStart rs -> starts.put(entityId, rs);
                    case RememberingStop ignored -> stops.add(entityId);
                    default -> throw new IllegalStateException(
                            entityId + " was in the remembering set but has state " + state);
                }
            }
            return new PendingRememberEntities(starts, stops);
        }

        public boolean pendingRememberedEntitiesExist() {
            return !remembering.isEmpty();
        }

        public boolean entityIdExists(String id) {
            return entities.get(id) != null;
        }

        @InternalStableApi
        public int size() {
            return entities.size();
        }

        @Override
        public String toString() {
            return entities.toString();
        }
    }

    /**
     * 创建 {@link Shard} 的本地部署 {@link Props}。
     */
    public static Props props(
            String typeName,
            String shardId,
            Function<String, Props> entityProps,
            ClusterShardingSettings settings,
            ShardRegion.MessageExtractor messageExtractor,
            Object handOffStopMessage,
            RememberEntitiesStore.Provider rememberEntitiesProvider,
            ActorRef rememberEntityStarterManager) {
        return Props.create(Shard.class, () -> new Shard(
                typeName,
                shardId,
                entityProps,
                settings,
                messageExtractor,
                handOffStopMessage,
                rememberEntitiesProvider,
                rememberEntityStarterManager)).withDeploy(Deploy.local);
    }

    private final StashSupport stashSupport = new StashSupport(getContext(), getSelf());

    private final String typeName;
    private final String shardId;
    private final Function<String, Props> entityProps;
    private final ClusterShardingSettings settings;
    private final ShardRegion.MessageExtractor messageExtractor;
    private final Object handOffStopMessage;
    private final ActorRef rememberEntityStarterManager;
    private final boolean verboseDebug;
    private final ActorRef rememberEntitiesStore;
    private final boolean rememberEntities;
    private final Entities entities;
    private final Optional<Duration> passivationStopTimeout;
    private final MessageBufferMap<String> messageBuffers = new MessageBufferMap<>();
    private final EntityPassivationStrategy passivationStrategy;
    private final Cancellable passivateIntervalTask;
    private final Optional<Lease> lease;
    private final Duration leaseRetryInterval;

    private Optional<ActorRef> handOffStopper = Optional.empty();
    private boolean preparingForShutdown = false;
    private CompletableFuture<Boolean> leaseAcquire = CompletableFuture.completedFuture(false);
    private boolean leaseReleaseHandled = false;

    public Shard(
            String typeName,
            String shardId,
            Function<String, Props> entityProps,
            ClusterShardingSettings settings,
            ShardRegion.MessageExtractor messageExtractor,
            Object handOffStopMessage,
            RememberEntitiesStore.Provider rememberEntitiesProvider,
            ActorRef rememberEntityStarterManager) {
        this.typeName = Objects.requireNonNull(typeName, "typeName");
        this.shardId = Objects.requireNonNull(shardId, "shardId");
        this.entityProps = Objects.requireNonNull(entityProps, "entityProps");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.messageExtractor = Objects.requireNonNull(messageExtractor, "messageExtractor");
        this.handOffStopMessage = handOffStopMessage;
        this.rememberEntityStarterManager = rememberEntityStarterManager;

        Config config = getContext().getSystem().settings().config();
        this.verboseDebug = config.getBoolean("tapio.cluster.sharding.verbose-debug-logging");
        if (rememberEntitiesProvider != null) {
            ActorRef store = getContext().actorOf(
                    rememberEntitiesProvider.shardStoreProps(shardId).withDeploy(Deploy.local),
                    "RememberEntitiesStore");
            getContext().watchWith(store, new RememberEntityStoreCrashed(store));
            this.rememberEntitiesStore = store;
            this.rememberEntities = true;
        } else {
            this.rememberEntitiesStore = null;
            this.rememberEntities = false;
        }

        boolean failOnInvalidStateTransition =
                config.getBoolean("tapio.cluster.sharding.fail-on-invalid-entity-state-transition");
        this.entities = new Entities(log(), settings.rememberEntities(), verboseDebug, failOnInvalidStateTransition);

        String stopTimeoutPath = "tapio.cluster.sharding.passivation.stop-timeout";
        this.passivationStopTimeout = parsePassivationStopTimeout(config, stopTimeoutPath);

        this.passivationStrategy = EntityPassivationStrategy.create(settings);
        Duration interval = passivationStrategy.interval();
        if (!interval.isZero() && !interval.isNegative()) {
            this.passivateIntervalTask = getContext().getSystem().scheduler().scheduleWithFixedDelay(
                    interval,
                    interval,
                    getSelf(),
                    PassivateIntervalTick.INSTANCE,
                    getContext().getDispatcher(),
                    getSelf());
        } else {
            this.passivateIntervalTask = null;
        }

        if (settings.leaseSettings().isPresent()) {
            LeaseUsageSettings ls = settings.leaseSettings().get();
            String leaseName = ls.getLeaseName().isEmpty()
                    ? getContext().getSystem().settings().name() + "-shard-" + typeName + "-" + shardId
                    : ls.getLeaseName() + "-" + shardId;
            Lease created = LeaseProvider.get(getContext().getSystem()).getLease(
                    leaseName,
                    ls.leaseImplementation(),
                    Cluster.get(getContext().getSystem()).selfAddress().hostPort());
            this.lease = Optional.of(created);
            this.leaseRetryInterval = ls.getLeaseRetryInterval();
        } else {
            this.lease = Optional.empty();
            this.leaseRetryInterval = Duration.ofSeconds(5);
        }
    }

    private void stash() {
        stashSupport.stash();
    }

    private void unstashAll() {
        stashSupport.unstashAll();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .matchAny(msg -> {
                    throw new IllegalStateException("Default receive never expected to actually be used");
                })
                .build();
    }

    @Override
    public void preStart() {
        Cluster.get(getContext().getSystem()).subscribe(
                getSelf(),
                ClusterEvent.SubscriptionInitialStateMode.InitialStateAsEvents,
                ClusterEvent.MemberPreparingForShutdown.class,
                ClusterEvent.MemberReadyForShutdown.class);
        acquireLeaseIfNeeded();
    }

    @Override
    public void preRestart(Throwable reason, Optional<Object> message) throws Exception {
        try {
            unstashAll();
        } finally {
            super.preRestart(reason, message);
        }
    }

    @Override
    public void postStop() throws Exception {
        if (passivateIntervalTask != null) {
            passivateIntervalTask.cancel();
        }
        if (!leaseReleaseHandled) {
            releaseLease();
        }
        log().debug("{}: Shard [{}] shutting down", typeName, shardId);
        try {
            unstashAll();
        } finally {
            super.postStop();
        }
    }

    private void acquireLeaseIfNeeded() {
        if (lease.isPresent()) {
            tryGetLease(lease.get());
            getContext().become(awaitingLease());
        } else {
            tryLoadRememberedEntities();
        }
    }

    private Receive awaitingLease() {
        return receiveBuilder()
                .match(LeaseAcquireResult.class, res -> res.acquired(), res -> {
                    log().debug("{}: Lease acquired", typeName);
                    tryLoadRememberedEntities();
                })
                .match(LeaseAcquireResult.class, res -> !res.acquired() && res.reason().isEmpty(), res -> {
                    log().error("{}: Failed to get lease for shard id [{}]. Retry in {}",
                            typeName, shardId, leaseRetryInterval);
                    getTimers().startSingleTimer(LEASE_RETRY_TIMER, LeaseRetry.INSTANCE, leaseRetryInterval);
                })
                .match(LeaseAcquireResult.class, res -> !res.acquired() && res.reason().isPresent(), res -> {
                    log().error(res.reason().get(), "{}: Failed to get lease for shard id [{}]. Retry in {}",
                            typeName, shardId, leaseRetryInterval);
                    getTimers().startSingleTimer(LEASE_RETRY_TIMER, LeaseRetry.INSTANCE, leaseRetryInterval);
                })
                .match(LeaseRetry.class, ignored -> lease.ifPresent(this::tryGetLease))
                .match(LeaseLost.class, this::receiveLeaseLost)
                .match(ClusterEvent.MemberEvent.class, this::receiveMemberEvent)
                .match(ShardCoordinator.Internal.HandOff.class, h -> shardId.equals(h.shard()),
                        h -> handOffWhileInitializing(getSender()))
                .match(LeaseLost.class, this::receiveLeaseLost)
                .match(ShardCoordinator.Internal.CoordinatorMessage.class, this::receiveCoordinatorMessage)
                .matchAny(msg -> {
                    if (verboseDebug) {
                        log().debug("{}: Got msg of type [{}] from [{}] while waiting for lease, stashing",
                                typeName, msg.getClass().getName(), getSender());
                    }
                    stash();
                })
                .build();
    }

    private void receiveMemberEvent(ClusterEvent.MemberEvent event) {
        if (event instanceof ClusterEvent.MemberReadyForShutdown
                || event instanceof ClusterEvent.MemberPreparingForShutdown) {
            if (!preparingForShutdown) {
                log().info("{}: Preparing for shutdown", typeName);
                preparingForShutdown = true;
            }
        }
    }

    private void tryGetLease(Lease l) {
        log().info("{}: Acquiring lease {}", typeName, l.getSettings());
        ActorRef self = getSelf();
        CompletableFuture<Boolean> acquireFuture;
        try {
            acquireFuture = l.acquire(reason -> self.tell(new LeaseLost(reason), ActorRef.noSender))
                    .toCompletableFuture();
        } catch (Throwable t) {
            acquireFuture = CompletableFuture.failedFuture(t);
        }
        this.leaseAcquire = acquireFuture;
        acquireFuture.whenComplete((acquired, throwable) -> {
            LeaseAcquireResult result;
            if (throwable != null) {
                Throwable unwrapped = (throwable instanceof CompletionException ce && ce.getCause() != null)
                        ? ce.getCause()
                        : throwable;
                result = new LeaseAcquireResult(false, Optional.of(unwrapped));
            } else {
                result = new LeaseAcquireResult(Boolean.TRUE.equals(acquired), Optional.empty());
            }
            self.tell(result, ActorRef.noSender);
        });
    }

    private void tryLoadRememberedEntities() {
        if (rememberEntitiesStore != null) {
            log().debug("{}: Waiting for load of entity ids using [{}] to complete", typeName, rememberEntitiesStore);
            rememberEntitiesStore.tell(RememberEntitiesStore.ShardStore.GetEntities.INSTANCE, getSelf());
            getTimers().startSingleTimer(
                    REMEMBER_ENTITY_TIMEOUT_KEY,
                    new RememberEntityTimeout(RememberEntitiesStore.ShardStore.GetEntities.INSTANCE),
                    settings.tuningParameters().waitingForStateTimeout());
            getContext().become(awaitingRememberedEntities());
        } else {
            shardInitialized();
        }
    }

    private Receive awaitingRememberedEntities() {
        return receiveBuilder()
                .match(RememberEntitiesStore.ShardStore.RememberedEntities.class, re -> {
                    getTimers().cancel(REMEMBER_ENTITY_TIMEOUT_KEY);
                    onEntitiesRemembered(re.entities());
                })
                .match(RememberEntityTimeout.class,
                        rt -> RememberEntitiesStore.ShardStore.GetEntities.INSTANCE.equals(rt.operation()),
                        rt -> loadingEntityIdsFailed())
                .match(ShardCoordinator.Internal.HandOff.class, h -> shardId.equals(h.shard()),
                        h -> handOffWhileInitializing(getSender()))
                .match(LeaseLost.class, this::receiveLeaseLost)
                .match(ShardCoordinator.Internal.CoordinatorMessage.class, this::receiveCoordinatorMessage)
                .match(ClusterEvent.MemberEvent.class, this::receiveMemberEvent)
                .matchAny(msg -> {
                    if (verboseDebug) {
                        log().debug("{}: Got msg of type [{}] from [{}] while waiting for remember entities, stashing",
                                typeName, msg.getClass().getName(), getSender());
                    }
                    stash();
                })
                .build();
    }

    private void loadingEntityIdsFailed() {
        log().error(
                "{}: Failed to load initial entity ids from remember entities store within [{}], stopping shard for backoff and restart",
                typeName,
                settings.tuningParameters().waitingForStateTimeout());
        getContext().stop(getSelf());
    }

    private void onEntitiesRemembered(Set<String> ids) {
        if (!ids.isEmpty()) {
            entities.alreadyRemembered(ids);
            log().debug("{}: Restarting set of [{}] entities", typeName, ids.size());
            if (rememberEntityStarterManager != null) {
                rememberEntityStarterManager.tell(
                        new RememberEntityStarterManager.StartEntities(getSelf(), shardId, ids),
                        getSelf());
            }
        }
        shardInitialized();
    }

    private void shardInitialized() {
        log().debug("{}: Shard initialized", typeName);
        getContext().getParent().tell(new ShardRegion.ShardInitialized(shardId), getSelf());
        getContext().become(idle());
        unstashAll();
    }

    private Receive idle() {
        return receiveBuilder()
                .match(Terminated.class, t -> receiveTerminated(t.actor()))
                .match(ClusterEvent.MemberEvent.class, this::receiveMemberEvent)
                .match(EntityTerminated.class, et -> entityTerminated(et.ref()))
                .match(ShardCoordinator.Internal.CoordinatorMessage.class, this::receiveCoordinatorMessage)
                .match(RememberEntityCommand.class, this::receiveRememberEntityCommand)
                .match(ShardRegion.StartEntity.class, se -> startEntity(se.entityId(), Optional.of(getSender())))
                .match(ShardRegion.ShardsUpdated.class, ignored -> {
                })
                .match(ShardRegion.Passivate.class, p -> passivate(getSender(), p.stopMessage()))
                .match(PassivateIntervalTick.class, ignored -> passivateEntitiesAfterInterval())
                .match(PassivationStopTimeoutForEntity.class,
                        pst -> passivationStopTimedOut(pst.entityId(), pst.ref()))
                .match(PassivationStopTimeout.class, pst -> passivationStopTimedOut(pst.entityId()))
                .match(ShardQuery.class, this::receiveShardQuery)
                .match(LeaseLost.class, this::receiveLeaseLost)
                .match(RememberEntityStoreCrashed.class, this::rememberEntityStoreCrashed)
                .match(Object.class, this::isEntityMessage, msg -> deliverMessage(msg, getSender()))
                .build();
    }

    private boolean isEntityMessage(Object msg) {
        String id = messageExtractor.entityId(msg);
        return id != null;
    }

    private void rememberUpdate(Set<String> add, Set<String> remove) {
        if (rememberEntitiesStore == null) {
            onUpdateDone(add, remove);
        } else {
            sendToRememberStore(rememberEntitiesStore, add, remove);
        }
    }

    private void sendToRememberStore(ActorRef store, Set<String> storingStarts, Set<String> storingStops) {
        if (verboseDebug) {
            log().debug("{}: Remember update [{}] and stops [{}] triggered",
                    typeName, String.join(", ", storingStarts), String.join(", ", storingStops));
        }
        long startTimeNanos = System.nanoTime();
        RememberEntitiesStore.ShardStore.Update update =
                new RememberEntitiesStore.ShardStore.Update(Set.copyOf(storingStarts), Set.copyOf(storingStops));
        store.tell(update, getSelf());
        getTimers().startSingleTimer(
                REMEMBER_ENTITY_TIMEOUT_KEY,
                new RememberEntityTimeout(update),
                settings.tuningParameters().updatingStateTimeout());
        getContext().become(waitingForRememberEntitiesStore(update, startTimeNanos));
    }

    private Receive waitingForRememberEntitiesStore(
            RememberEntitiesStore.ShardStore.Update update,
            long startTimeNanos) {
        return receiveBuilder()
                .match(RememberEntitiesStore.ShardStore.UpdateDone.class, ud -> {
                    long durationNanos = System.nanoTime() - startTimeNanos;
                    if (verboseDebug) {
                        log().debug("{}: Update done for ids, started [{}], stopped [{}]. Duration {} ms",
                                typeName,
                                String.join(", ", ud.started()),
                                String.join(", ", ud.stopped()),
                                Duration.ofNanos(durationNanos).toMillis());
                    }
                    getTimers().cancel(REMEMBER_ENTITY_TIMEOUT_KEY);
                    onUpdateDone(ud.started(), ud.stopped());
                })
                .match(RememberEntityTimeout.class, rt -> update.equals(rt.operation()), rt -> {
                    log().error("{}: Remember entity store did not respond, restarting shard", typeName);
                    throw new RuntimeException(
                            "Async write timed out after " + settings.tuningParameters().updatingStateTimeout());
                })
                .match(ShardRegion.StartEntity.class, se -> startEntity(se.entityId(), Optional.of(getSender())))
                .match(ClusterEvent.MemberEvent.class, this::receiveMemberEvent)
                .match(Terminated.class, t -> receiveTerminated(t.actor()))
                .match(EntityTerminated.class, et -> entityTerminated(et.ref()))
                .match(ShardCoordinator.Internal.CoordinatorMessage.class, ignored -> stash())
                .match(RememberEntityCommand.class, this::receiveRememberEntityCommand)
                .match(LeaseLost.class, this::receiveLeaseLost)
                .match(ShardRegion.Passivate.class, p -> {
                    if (verboseDebug) {
                        log().debug("{}: Passivation of [{}] arrived while updating",
                                typeName,
                                entities.entityId(getSender()).orElse("Unknown actor " + getSender()));
                    }
                    passivate(getSender(), p.stopMessage());
                })
                .match(PassivationStopTimeoutForEntity.class,
                        pst -> passivationStopTimedOut(pst.entityId(), pst.ref()))
                .match(PassivationStopTimeout.class, pst -> passivationStopTimedOut(pst.entityId()))
                .match(ShardQuery.class, this::receiveShardQuery)
                .match(PassivateIntervalTick.class, ignored -> stash())
                .match(RememberEntityStoreCrashed.class, this::rememberEntityStoreCrashed)
                .match(ShardRegion.ShardsUpdated.class, ignored -> {
                })
                .match(Object.class, this::isEntityMessage, msg -> deliverMessage(msg, getSender()))
                .matchAny(msg -> {
                    log().warning(
                            "{}: Stashing unexpected message [{}] while waiting for remember entities update of starts [{}], stops [{}]",
                            typeName,
                            msg.getClass().getName(),
                            String.join(", ", update.started()),
                            String.join(", ", update.stopped()));
                    stash();
                })
                .build();
    }

    private void onUpdateDone(Set<String> starts, Set<String> stops) {
        for (String entityId : starts) {
            EntityState stateBeforeStart = entities.entityState(entityId);
            getOrCreateEntity(entityId);
            if (!rememberEntities) {
                passivateEntities(passivationStrategy.entityTouched(entityId));
            }
            sendMsgBuffer(entityId);
            if (stateBeforeStart instanceof RememberingStart rs) {
                for (ActorRef ackTarget : rs.ackTo()) {
                    ackTarget.tell(new ShardRegion.StartEntityAck(entityId, shardId), getSelf());
                }
            }
        }
        for (String entityId : stops) {
            EntityState state = entities.entityState(entityId);
            if (state == RememberingStop.INSTANCE) {
                passivateCompleted(entityId);
            } else {
                throw new IllegalStateException(
                        "Unexpected state [" + state + "] when storing stop completed for entity id [" + entityId + "]");
            }
        }

        PendingRememberEntities pending = entities.pendingRememberEntities();
        if (pending.starts().isEmpty() && pending.stops().isEmpty()) {
            if (verboseDebug) {
                log().debug("{}: Update complete, no pending updates, going to idle", typeName);
            }
            unstashAll();
            getContext().become(idle());
        } else {
            Set<String> pendingStartIds = pending.starts().keySet();
            if (verboseDebug) {
                log().debug("{}: Update complete, pending updates, doing another write. Starts [{}], stops [{}]",
                        typeName, String.join(", ", pendingStartIds), String.join(", ", pending.stops()));
            }
            rememberUpdate(pendingStartIds, pending.stops());
        }
    }

    private void receiveLeaseLost(LeaseLost msg) {
        String reasonText = msg.reason().map(r -> " Reason for losing lease: " + r).orElse("");
        log().error(
                "{}: Shard id [{}] lease lost, stopping shard and killing [{}] entities.{}",
                typeName,
                shardId,
                entities.size(),
                reasonText);
        getContext().stop(getSelf());
    }

    private void receiveRememberEntityCommand(RememberEntityCommand msg) {
        switch (msg) {
            case RestartTerminatedEntity rte -> {
                String entityId = rte.entity();
                EntityState state = entities.entityState(entityId);
                if (state == WaitingForRestart.INSTANCE) {
                    if (verboseDebug) {
                        log().debug("{}: Restarting entity unexpectedly terminated entity [{}]", typeName, entityId);
                    }
                    getOrCreateEntity(entityId);
                } else if (state instanceof Active) {
                    if (verboseDebug) {
                        log().debug("{}: Got RestartTerminatedEntity for [{}] but it is already running",
                                typeName, entityId);
                    }
                } else {
                    throw new IllegalStateException(
                            "Unexpected state for [" + entityId + "] when getting RestartTerminatedEntity: ["
                                    + state + "]");
                }
            }
            case EntitiesMovedToOtherShard moved -> {
                Set<String> movedEntityIds = moved.ids();
                log().info("{}: Clearing [{}] remembered entities started elsewhere because of changed shard id extractor",
                        typeName, movedEntityIds.size());
                for (String entityId : movedEntityIds) {
                    EntityState state = entities.entityState(entityId);
                    if (state == RememberedButNotCreated.INSTANCE) {
                        entities.rememberingStop(entityId);
                    } else {
                        throw new IllegalStateException(
                                "Unexpected state for [" + entityId + "] when getting ShardIdsMoved: [" + state + "]");
                    }
                }
                rememberUpdate(Set.of(), movedEntityIds);
            }
        }
    }

    private void startEntity(String entityId, Optional<ActorRef> ackTo) {
        EntityState state = entities.entityState(entityId);
        switch (state) {
            case Active ignored -> {
                if (verboseDebug) {
                    log().debug("{}: Request to start entity [{}] (Already started)", typeName, entityId);
                }
                if (!rememberEntities) {
                    passivateEntities(passivationStrategy.entityTouched(entityId));
                }
                ackTo.ifPresent(target -> target.tell(new ShardRegion.StartEntityAck(entityId, shardId), getSelf()));
            }
            case RememberingStart ignored -> entities.rememberingStart(entityId, ackTo);
            case RememberedButNotCreated ignored -> startRememberedOrWaitingEntity(entityId, state, ackTo);
            case WaitingForRestart ignored -> startRememberedOrWaitingEntity(entityId, state, ackTo);
            case Passivating ignored -> messageBuffers.append(
                    entityId,
                    new ShardRegion.StartEntity(entityId),
                    ackTo.orElse(ActorRef.noSender));
            case RememberingStop ignored -> stash();
            case NoState ignored -> {
                log().debug("{}: Request to start entity [{}] and ack to [{}]", typeName, entityId, ackTo);
                boolean writeInProgress = entities.pendingRememberedEntitiesExist();
                entities.rememberingStart(entityId, ackTo);
                if (!writeInProgress) {
                    rememberUpdate(Set.of(entityId), Set.of());
                }
            }
        }
    }

    private void cancelPendingRestart(String entityId, EntityState previous) {
        if (previous == WaitingForRestart.INSTANCE) {
            getTimers().cancel(new RestartTerminatedEntity(entityId));
        }
    }

    private void startRememberedOrWaitingEntity(String entityId, EntityState state, Optional<ActorRef> ackTo) {
        log().debug("{}: Request to start entity [{}] (in state [{}])", typeName, entityId, state);
        getOrCreateEntity(entityId);
        cancelPendingRestart(entityId, state);
        ackTo.ifPresent(target -> target.tell(new ShardRegion.StartEntityAck(entityId, shardId), getSelf()));
    }

    private void receiveCoordinatorMessage(ShardCoordinator.Internal.CoordinatorMessage msg) {
        if (msg instanceof ShardCoordinator.Internal.HandOff h) {
            if (shardId.equals(h.shard())) {
                handOff(getSender());
            } else {
                log().warning("{}: Shard [{}] can not hand off for another Shard [{}]", typeName, shardId, h.shard());
            }
        } else {
            unhandled(msg);
        }
    }

    private void receiveShardQuery(ShardQuery msg) {
        switch (msg) {
            case GetCurrentShardState ignored -> {
                Set<String> activeIds = entities.activeEntityIds();
                if (verboseDebug) {
                    log().debug("{}: GetCurrentShardState, full state: [{}], active: [{}]",
                            typeName, entities, activeIds);
                }
                getSender().tell(new CurrentShardState(shardId, activeIds), getSelf());
            }
            case GetShardStats ignored -> getSender().tell(new ShardStats(shardId, entities.size()), getSelf());
        }
    }

    private void handOff(ActorRef replyTo) {
        if (handOffStopper.isPresent()) {
            log().warning("{}: HandOff shard [{}] received during existing handOff", typeName, shardId);
            return;
        }
        getTimers().cancelAll();
        log().debug("{}: HandOff shard [{}]", typeName, shardId);
        Set<ActorRef> activeEntities = entities.activeEntities();
        if (preparingForShutdown) {
            log().info("{}: HandOff shard [{}] while preparing for shutdown. Stopping right away.", typeName, shardId);
            for (ActorRef entity : activeEntities) {
                entity.tell(handOffStopMessage, getSelf());
            }
            replyTo.tell(new ShardCoordinator.Internal.ShardStopped(shardId), getSelf());
            getContext().stop(getSelf());
        } else if (!activeEntities.isEmpty()) {
            log().debug("{}: Starting HandOffStopper for shard [{}] to terminate [{}] entities.",
                    typeName, shardId, activeEntities.size());
            for (ActorRef entity : activeEntities) {
                getContext().unwatch(entity);
            }
            ActorRef stopper = getContext().watch(getContext().actorOf(
                    ShardRegion.HandOffStopper.props(
                            typeName,
                            shardId,
                            replyTo,
                            activeEntities,
                            handOffStopMessage,
                            settings.tuningParameters().handOffTimeout()),
                    "HandOffStopper"));
            this.handOffStopper = Optional.of(stopper);
            getContext().become(awaitingHandOffStopper(replyTo, Set.of()));
        } else {
            replyTo.tell(new ShardCoordinator.Internal.ShardStopped(shardId), getSelf());
            getContext().stop(getSelf());
        }
    }

    private void replyShardStopped(ActorRef primaryReplyTo, Set<ActorRef> additionalReplyTo) {
        primaryReplyTo.tell(new ShardCoordinator.Internal.ShardStopped(shardId), getSelf());
        for (ActorRef ref : additionalReplyTo) {
            ref.tell(new ShardCoordinator.Internal.ShardStopped(shardId), getSelf());
        }
    }

    private Receive awaitingHandOffStopper(ActorRef primaryReplyTo, Set<ActorRef> additionalReplyTo) {
        return receiveBuilder()
                .match(Terminated.class, t -> {
                    if (handOffStopper.isPresent() && handOffStopper.get().equals(t.actor())) {
                        for (ActorRef ref : additionalReplyTo) {
                            ref.tell(new ShardCoordinator.Internal.ShardStopped(shardId), getSelf());
                        }
                        getContext().stop(getSelf());
                    }
                })
                .match(ShardCoordinator.Internal.HandOff.class, h -> shardId.equals(h.shard()), h -> {
                    ActorRef replyTo = getSender();
                    if (!replyTo.equals(primaryReplyTo) && !additionalReplyTo.contains(replyTo)) {
                        log().debug("{}: HandOff shard [{}] received during existing handOff from [{}]",
                                typeName, shardId, replyTo);
                        Set<ActorRef> next = new HashSet<>(additionalReplyTo);
                        next.add(replyTo);
                        getContext().become(awaitingHandOffStopper(primaryReplyTo, Set.copyOf(next)));
                    }
                })
                .match(ShardCoordinator.Internal.HandOff.class, h -> !shardId.equals(h.shard()),
                        h -> log().warning("{}: Shard [{}] can not hand off for another Shard [{}]",
                                typeName, shardId, h.shard()))
                .match(LeaseLost.class, ll -> {
                    replyShardStopped(primaryReplyTo, additionalReplyTo);
                    receiveLeaseLost(ll);
                })
                .match(ClusterEvent.MemberEvent.class, me -> {
                    receiveMemberEvent(me);
                    if (preparingForShutdown) {
                        log().info("{}: Shard [{}] preparing for shutdown while handing off. Stopping right away.",
                                typeName, shardId);
                        replyShardStopped(primaryReplyTo, additionalReplyTo);
                        getContext().stop(getSelf());
                    }
                })
                .match(PassivationStopTimeoutForEntity.class, ignored -> {
                })
                .match(PassivationStopTimeout.class, ignored -> {
                })
                .match(PassivateIntervalTick.class, ignored -> {
                })
                .build();
    }

    private void handOffWhileInitializing(ActorRef replyTo) {
        replyTo.tell(new ShardCoordinator.Internal.ShardStopped(shardId), getSelf());
        getTimers().cancel(LEASE_RETRY_TIMER);
        getTimers().cancel(REMEMBER_ENTITY_TIMEOUT_KEY);
        if (preparingForShutdown) {
            log().info("{}: HandOff shard [{}] while preparing for shutdown. Stopping right away.", typeName, shardId);
            getContext().stop(getSelf());
        } else {
            getContext().become(awaitingLeaseCleanup());
            unstashAll();
            if (lease.isPresent()) {
                log().debug("{}: HandOff shard [{}] waiting for outstanding lease operations", typeName, shardId);
                getTimers().startSingleTimer(
                        LEASE_CLEANUP_TIMEOUT_KEY,
                        LeaseCleanupTimeout.INSTANCE,
                        settings.tuningParameters().handOffTimeout());
                if (leaseAcquire.isDone()) {
                    boolean declined = !leaseAcquire.isCompletedExceptionally()
                            && Boolean.FALSE.equals(leaseAcquire.getNow(null));
                    onLeaseAcquireCompletedDuringHandOff(declined);
                }
            } else {
                getSelf().tell(LeaseReleaseCompleted.INSTANCE, ActorRef.noSender);
            }
        }
    }

    private Receive awaitingLeaseCleanup() {
        return receiveBuilder()
                .match(LeaseAcquireResult.class, res -> {
                    if (!leaseReleaseHandled) {
                        onLeaseAcquireCompletedDuringHandOff(!res.acquired() && res.reason().isEmpty());
                    }
                })
                .match(LeaseReleaseCompleted.class, ignored -> getContext().stop(getSelf()))
                .match(LeaseCleanupTimeout.class, ignored -> {
                    log().warning(
                            "{}: HandOff shard [{}] stopping after outstanding lease operations did not complete within [{}]",
                            typeName,
                            shardId,
                            settings.tuningParameters().handOffTimeout());
                    getContext().stop(getSelf());
                })
                .match(ShardQuery.class, this::receiveShardQuery)
                .match(ShardCoordinator.Internal.HandOff.class, h -> shardId.equals(h.shard()),
                        h -> getSender().tell(new ShardCoordinator.Internal.ShardStopped(shardId), getSelf()))
                .match(ClusterEvent.MemberEvent.class, me -> {
                    receiveMemberEvent(me);
                    if (preparingForShutdown) {
                        log().info("{}: Shard [{}] preparing for shutdown while awaiting lease cleanup. Stopping right away.",
                                typeName, shardId);
                        getContext().stop(getSelf());
                    }
                })
                .match(LeaseLost.class, ignored -> {
                })
                .match(LeaseRetry.class, ignored -> {
                })
                .matchAny(msg -> getContext().getSystem().deadLetters().tell(
                        new Dropped(msg, "Shard is handing off while awaiting lease cleanup", getSender(), getSelf()),
                        ActorRef.noSender))
                .build();
    }

    private void onLeaseAcquireCompletedDuringHandOff(boolean declined) {
        leaseReleaseHandled = true;
        if (declined) {
            getSelf().tell(LeaseReleaseCompleted.INSTANCE, ActorRef.noSender);
        } else {
            releaseLease().whenComplete((v, err) -> getSelf().tell(LeaseReleaseCompleted.INSTANCE, ActorRef.noSender));
        }
    }

    private void receiveTerminated(ActorRef ref) {
        if (handOffStopper.isPresent() && handOffStopper.get().equals(ref)) {
            getContext().stop(getSelf());
        }
    }

    private void entityTerminated(ActorRef ref) {
        Optional<String> maybeId = entities.entityId(ref);
        if (maybeId.isEmpty()) {
            log().warning("{}: Unexpected entity terminated: {}", typeName, ref);
            return;
        }
        String entityId = maybeId.get();
        passivationStrategy.entityTerminated(entityId);
        EntityState currentState = entities.entityState(entityId);
        switch (currentState) {
            case RememberingStop ignored -> {
                if (verboseDebug) {
                    log().debug("{}: Stop of [{}] arrived, already is among the pending stops", typeName, entityId);
                }
            }
            case Active ignored -> {
                if (rememberEntitiesStore != null) {
                    log().debug("{}: Entity [{}] stopped without passivating, will restart after backoff",
                            typeName, entityId);
                    entities.waitingForRestart(entityId);
                    RestartTerminatedEntity msg = new RestartTerminatedEntity(entityId);
                    getTimers().startSingleTimer(msg, msg, settings.tuningParameters().entityRestartBackoff());
                } else {
                    log().debug("{}: Entity [{}] terminated", typeName, entityId);
                    entities.removeEntity(entityId);
                }
            }
            case Passivating ignored -> {
                getTimers().cancel(new PassivationStopTimeout(entityId));
                if (rememberEntitiesStore != null) {
                    if (entities.pendingRememberedEntitiesExist()) {
                        if (verboseDebug) {
                            log().debug(
                                    "{}: [{}] terminated after passivating, arrived while updating, adding it to batch of pending stops",
                                    typeName, entityId);
                        }
                        entities.rememberingStop(entityId);
                    } else {
                        entities.rememberingStop(entityId);
                        rememberUpdate(Set.of(), Set.of(entityId));
                    }
                } else {
                    if (messageBuffers.getOrEmpty(entityId).nonEmpty()) {
                        if (verboseDebug) {
                            log().debug("{}: [{}] terminated after passivating, buffered messages found, restarting",
                                    typeName, entityId);
                        }
                        entities.removeEntity(entityId);
                        getOrCreateEntity(entityId);
                        sendMsgBuffer(entityId);
                    } else {
                        if (verboseDebug) {
                            log().debug("{}: [{}] terminated after passivating", typeName, entityId);
                        }
                        entities.removeEntity(entityId);
                    }
                }
            }
            default -> log().warning(
                    "{}: Got a terminated for [{}], entityId [{}] which is in unexpected state [{}]",
                    typeName, entities.entity(entityId), entityId, currentState);
        }
    }

    private void passivate(ActorRef entity, Object stopMessage) {
        Optional<String> maybeId = entities.entityId(entity);
        if (maybeId.isEmpty()) {
            log().debug("{}: Unknown entity passivating [{}]. Not sending stopMessage back to entity",
                    typeName, entity);
            return;
        }
        String id = maybeId.get();
        if (entities.isPassivating(id)) {
            log().debug("{}: Passivation already in progress for [{}]. Not sending stopMessage back to entity",
                    typeName, id);
        } else if (messageBuffers.getOrEmpty(id).nonEmpty()) {
            log().debug("{}: Passivation when there are buffered messages for [{}], ignoring passivation",
                    typeName, id);
        } else {
            if (verboseDebug) {
                log().debug("{}: Passivation started for [{}]", typeName, id);
            }
            entities.entityPassivating(id);
            passivationStrategy.entityTerminated(id);
            entity.tell(stopMessage, getSelf());
            passivationStopTimeout.ifPresent(timeout -> getTimers().startSingleTimer(
                    new PassivationStopTimeout(id),
                    new PassivationStopTimeoutForEntity(id, entity),
                    timeout));
        }
    }

    private void passivationStopTimedOut(String entityId) {
        EntityState state = entities.entityState(entityId);
        if (state instanceof Passivating p) {
            passivationStopTimedOut(entityId, p.ref());
        }
    }

    private void passivationStopTimedOut(String entityId, ActorRef targetRef) {
        EntityState state = entities.entityState(entityId);
        if (state instanceof Passivating p && p.ref().equals(targetRef)) {
            log().warning(
                    "{}: Entity [{}] did not stop within [{}] after being sent its stop message for passivation, stopping it",
                    typeName,
                    entityId,
                    passivationStopTimeout.map(Duration::toString).orElse(""));
            getContext().stop(p.ref());
        }
    }

    private void passivateEntitiesAfterInterval() {
        passivateEntities(passivationStrategy.checkIdle());
    }

    private void passivateEntities(List<String> entitiesToPassivate) {
        if (!entitiesToPassivate.isEmpty()) {
            List<ActorRef> refsToPassivate = new ArrayList<>();
            for (String entityId : entitiesToPassivate) {
                if (entities.entityState(entityId) instanceof Active active) {
                    refsToPassivate.add(active.ref());
                }
            }
            if (!refsToPassivate.isEmpty()) {
                log().debug("{}: Passivating [{}] entities", typeName, refsToPassivate.size());
                for (ActorRef ref : refsToPassivate) {
                    passivate(ref, handOffStopMessage);
                }
            }
        }
    }

    private void passivateCompleted(String entityId) {
        boolean hasBufferedMessages = messageBuffers.getOrEmpty(entityId).nonEmpty();
        entities.removeEntity(entityId);
        if (hasBufferedMessages) {
            log().debug("{}: Entity stopped after passivation [{}], but will be started again due to buffered messages",
                    typeName, entityId);
            if (rememberEntities) {
                entities.rememberingStart(entityId, Optional.empty());
                if (!entities.pendingRememberedEntitiesExist()) {
                    rememberUpdate(Set.of(entityId), Set.of());
                }
            } else {
                getOrCreateEntity(entityId);
                sendMsgBuffer(entityId);
            }
        } else {
            log().debug("{}: Entity stopped after passivation [{}]", typeName, entityId);
        }
    }

    private void deliverMessage(Object msg, ActorRef snd) {
        String entityId = messageExtractor.entityId(msg);
        if (entityId == null || entityId.isEmpty()) {
            log().warning("{}: Id must not be empty, dropping message [{}]", typeName, msg.getClass().getName());
            getContext().getSystem().deadLetters().tell(
                    new Dropped(msg, "No recipient entity id", snd, getSelf()), ActorRef.noSender);
            return;
        }
        Object payload = messageExtractor.entityMessage(msg);
        if (payload instanceof ShardRegion.StartEntity se) {
            if (entities.pendingRememberedEntitiesExist()) {
                if (verboseDebug) {
                    log().debug("{}: StartEntity({}) from [{}], adding to batch", typeName, se.entityId(), snd);
                }
                EntityState previous = entities.entityState(entityId);
                entities.rememberingStart(entityId, Optional.of(snd));
                cancelPendingRestart(entityId, previous);
            } else {
                if (verboseDebug) {
                    log().debug("{}: StartEntity({}) from [{}], starting", typeName, se.entityId(), snd);
                }
                startEntity(se.entityId(), Optional.of(snd));
            }
            return;
        }
        EntityState state = entities.entityState(entityId);
        switch (state) {
            case Active active -> {
                if (verboseDebug) {
                    log().debug("{}: Delivering message of type [{}] to [{}]",
                            typeName, payload.getClass().getName(), entityId);
                }
                List<String> entitiesToPassivate = passivationStrategy.entityTouched(entityId);
                active.ref().tell(payload, snd);
                passivateEntities(entitiesToPassivate);
            }
            case RememberingStart ignored -> appendToMessageBuffer(entityId, msg, snd);
            case RememberingStop ignored -> appendToMessageBuffer(entityId, msg, snd);
            case Passivating ignored -> appendToMessageBuffer(entityId, msg, snd);
            case WaitingForRestart ignored -> startAndDeliverRemembered(entityId, payload, snd, state);
            case RememberedButNotCreated ignored -> startAndDeliverRemembered(entityId, payload, snd, state);
            case NoState ignored -> {
                if (!rememberEntities) {
                    ActorRef ref = getOrCreateEntity(entityId);
                    List<String> entitiesToPassivate = passivationStrategy.entityTouched(entityId);
                    ref.tell(payload, snd);
                    passivateEntities(entitiesToPassivate);
                } else if (entities.pendingRememberedEntitiesExist()) {
                    if (verboseDebug) {
                        log().debug(
                                "{}: Buffer message [{}] to [{}] (which is not started) because of write in progress for [{}]",
                                typeName, payload.getClass().getName(), entityId, entities.pendingRememberEntities());
                    }
                    appendToMessageBuffer(entityId, msg, snd);
                    entities.rememberingStart(entityId, Optional.empty());
                } else {
                    if (verboseDebug) {
                        log().debug("{}: Buffering message [{}] to [{}] and starting actor",
                                typeName, payload.getClass().getName(), entityId);
                    }
                    appendToMessageBuffer(entityId, msg, snd);
                    entities.rememberingStart(entityId, Optional.empty());
                    rememberUpdate(Set.of(entityId), Set.of());
                }
            }
        }
    }

    private void startAndDeliverRemembered(String entityId, Object payload, ActorRef snd, EntityState state) {
        if (verboseDebug) {
            log().debug("{}: Delivering message of type [{}] to [{}] (starting because [{}])",
                    typeName, payload.getClass().getName(), entityId, state);
        }
        ActorRef ref = getOrCreateEntity(entityId);
        cancelPendingRestart(entityId, state);
        ref.tell(payload, snd);
    }

    private ActorRef getOrCreateEntity(String id) {
        Optional<ActorRef> existing = entities.entity(id);
        if (existing.isPresent()) {
            return existing.get();
        }
        String name = URLEncoder.encode(id, StandardCharsets.UTF_8);
        ActorRef a = getContext().actorOf(entityProps.apply(id), name);
        getContext().watchWith(a, new EntityTerminated(a));
        log().debug("{}: Started entity [{}] with entity id [{}] in shard [{}]", typeName, a, id, shardId);
        entities.addEntity(id, a);
        return a;
    }

    private void appendToMessageBuffer(String id, Object msg, ActorRef snd) {
        if (messageBuffers.totalSize() >= settings.tuningParameters().bufferSize()) {
            if (log().isDebugEnabled()) {
                log().debug("{}: Buffer is full, dropping message of type [{}] for entity [{}]",
                        typeName, msg.getClass().getName(), id);
            }
            getContext().getSystem().deadLetters().tell(
                    new Dropped(msg, "Buffer for [" + id + "] is full", snd, getSelf()), ActorRef.noSender);
        } else {
            if (log().isDebugEnabled()) {
                log().debug("{}: Message of type [{}] for entity [{}] buffered",
                        typeName, msg.getClass().getName(), id);
            }
            messageBuffers.append(id, msg, snd);
        }
    }

    private void sendMsgBuffer(String entityId) {
        MessageBuffer messages = messageBuffers.getOrEmpty(entityId);
        messageBuffers.remove(entityId);
        if (messages.nonEmpty()) {
            getOrCreateEntity(entityId);
            log().debug("{}: Sending message buffer for entity [{}] ([{}] messages)",
                    typeName, entityId, messages.size());
            messages.forEach((msg, snd) -> {
                if (msg instanceof ShardRegion.StartEntity se) {
                    startEntity(se.entityId(), Optional.of(snd));
                } else {
                    deliverMessage(msg, snd);
                }
            });
        }
    }

    private void rememberEntityStoreCrashed(RememberEntityStoreCrashed msg) {
        throw new RuntimeException("Remember entities store [" + msg.store() + "] crashed");
    }

    private CompletionStage<Void> releaseLease() {
        if (lease.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        Lease l = lease.get();
        LoggingAdapter releaseLog = log();
        String tn = typeName;
        String id = shardId;
        CompletionStage<Boolean> released;
        try {
            released = l.release();
        } catch (Throwable t) {
            released = CompletableFuture.failedFuture(t);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        released.whenComplete((ok, err) -> {
            if (err != null) {
                Throwable unwrapped = (err instanceof CompletionException ce && ce.getCause() != null)
                        ? ce.getCause()
                        : err;
                releaseLog.error(
                        unwrapped,
                        "{}: Failed to release lease for shard id [{}]. Shard may not be able to start elsewhere until lease timeout",
                        tn,
                        id);
            } else if (!Boolean.TRUE.equals(ok)) {
                releaseLog.error(
                        "{}: Failed to release lease for shard id [{}]. Shard may not be able to start elsewhere until lease timeout",
                        tn,
                        id);
            }
            result.complete(null);
        });
        return result;
    }
}
