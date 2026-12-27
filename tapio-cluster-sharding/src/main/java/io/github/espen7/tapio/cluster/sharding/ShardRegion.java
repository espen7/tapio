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

import io.github.espen7.tapio.Done;
import io.github.espen7.tapio.actor.AbstractLoggingActorWithTimers;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.CoordinatedShutdown;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.ClusterSettings;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.MemberStatus;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntitiesStore;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntityStarterManager;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.util.MessageBuffer;
import io.github.espen7.tapio.util.MessageBufferMap;

import java.io.Serializable;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 分片区域 Actor，负责在集群节点间按分片路由消息、发现继任协调器与托管本地 {@link Shard}。
 */
public final class ShardRegion extends AbstractLoggingActorWithTimers {

    /**
     * 从业务消息提取实体 ID、实体消息与分片 ID 的接口。
     */
    public interface MessageExtractor {
        /**
         * 提取目标实体标识。
         *
         * @param message 入站消息
         * @return 实体 ID，若不匹配则返回 {@code null}
         */
        String entityId(Object message);

        /**
         * 提取转发给实体 Actor 的实际消息载荷。
         *
         * @param message 入站消息
         * @return 实体消息
         */
        Object entityMessage(Object message);

        /**
         * 提取分片标识。
         *
         * @param message 入站消息
         * @return 分片 ID，若不匹配则返回 {@code null}
         */
        String shardId(Object message);
    }

    /**
     * 基于实体 ID 哈希取模的 {@link MessageExtractor} 抽象基类。
     */
    public abstract static class HashCodeMessageExtractor implements MessageExtractor {
        private final int maxNumberOfShards;

        protected HashCodeMessageExtractor(int maxNumberOfShards) {
            if (maxNumberOfShards <= 0) {
                throw new IllegalArgumentException("maxNumberOfShards must be > 0");
            }
            this.maxNumberOfShards = maxNumberOfShards;
        }

        @Override
        public Object entityMessage(Object message) {
            return message;
        }

        @Override
        public String shardId(Object message) {
            if (message instanceof StartEntity se) {
                return String.valueOf(Math.abs(se.entityId().hashCode()) % maxNumberOfShards);
            }
            String id = entityId(message);
            if (id == null) {
                return null;
            }
            return String.valueOf(Math.abs(id.hashCode()) % maxNumberOfShards);
        }
    }

    /** 实体向所属 {@link Shard} 发送的钝化请求。 */
    public record Passivate(Object stopMessage) implements Serializable {
    }

    /** 显式启动指定实体（即使尚未发送业务消息）。 */
    public record StartEntity(String entityId) implements ClusterShardingSerializable {
    }

    /** {@link StartEntity} 的确认响应。 */
    public record StartEntityAck(String entityId, String shardId) implements ClusterShardingSerializable {
    }

    /** 触发优雅下线：向协调器或本地分片交还所有分片。 */
    public enum GracefulShutdown {
        INSTANCE
    }

    /** 查询本地 ShardRegion 统计。 */
    public enum GetShardRegionStats implements ClusterShardingSerializable {
        INSTANCE
    }

    /** 本地 ShardRegion 统计响应。 */
    public record ShardRegionStats(Map<String, Integer> stats, Set<String> failed)
            implements ClusterShardingSerializable {
    }

    /** 查询整个集群各 ShardRegion 的统计信息。 */
    public record GetClusterShardingStats(Duration timeout) implements ClusterShardingSerializable {
    }

    /** 全集群分片统计响应。 */
    public record ClusterShardingStats(Map<Address, ShardRegionStats> regions)
            implements ClusterShardingSerializable {
    }

    /** 查询当前所有注册 region 的节点地址。 */
    public enum GetCurrentRegions implements ClusterShardingSerializable {
        INSTANCE
    }

    /** 当前所有注册 region 的节点地址响应。 */
    public record CurrentRegions(Set<Address> regions) implements ClusterShardingSerializable {
    }

    /** 查询本地 ShardRegion 状态。 */
    public enum GetShardRegionState implements ClusterShardingSerializable {
        INSTANCE
    }

    /** 单个分片与其实体 ID 集合。 */
    public record ShardState(String shardId, Set<String> entityIds) {
    }

    /** 本地 ShardRegion 状态响应（含查询超时的分片集合）。 */
    public record CurrentShardRegionState(Set<ShardState> shards, Set<String> failed) {
    }

    /** INTERNAL API：查询本地 ShardRegion 是否已向协调器完成注册。 */
    @InternalApi
    public enum GetShardRegionStatus {
        INSTANCE
    }

    /** INTERNAL API：本地 ShardRegion 注册状态响应。 */
    @InternalApi
    public record ShardRegionStatus(String typeName, boolean registeredWithCoordinator) {
    }

    /** INTERNAL API：分片完成租约获取与记住实体加载后发回 Region 的就绪通知。 */
    @InternalApi
    public record ShardInitialized(String shardId) {
    }

    /** INTERNAL API：崩溃后经退避重新启动分片的内部消息。 */
    @InternalApi
    public record RestartShard(String shardId) {
    }

    /** INTERNAL API：活动分片数变化通知。 */
    @InternalApi
    public record ShardsUpdated(int activeShards) implements DeadLetterSuppression {
    }

    /**
     * INTERNAL API：在分片 HandOff 阶段向活动实体发送停止消息，超时未停则强制终止的辅助 Actor。
     */
    @InternalApi
    public static final class HandOffStopper extends AbstractLoggingActorWithTimers {

        private enum StopTimeout {
            INSTANCE
        }

        private enum StopTimeoutWarning {
            INSTANCE
        }

        private static final Duration STOP_TIMEOUT_WARNING_AFTER = Duration.ofSeconds(5);

        /**
         * 创建 {@link HandOffStopper} 的本地部署 {@link Props}。
         */
        public static Props props(
                String typeName,
                String shard,
                ActorRef replyTo,
                Set<ActorRef> entities,
                Object stopMessage,
                Duration handoffTimeout) {
            return Props.create(HandOffStopper.class, () -> new HandOffStopper(
                    typeName, shard, replyTo, entities, stopMessage, handoffTimeout)).withDeploy(Deploy.local);
        }

        private final String typeName;
        private final String shard;
        private final ActorRef replyTo;
        private final Object stopMessage;
        private final Duration entityHandOffTimeout;
        private final Set<ActorRef> remaining;

        private HandOffStopper(
                String typeName,
                String shard,
                ActorRef replyTo,
                Set<ActorRef> entities,
                Object stopMessage,
                Duration handoffTimeout) {
            this.typeName = typeName;
            this.shard = shard;
            this.replyTo = replyTo;
            this.stopMessage = stopMessage;
            Duration minus5 = handoffTimeout.minusSeconds(5);
            this.entityHandOffTimeout = minus5.compareTo(Duration.ofSeconds(1)) >= 0
                    ? minus5
                    : Duration.ofSeconds(1);
            this.remaining = new HashSet<>(entities);

            getTimers().startSingleTimer(StopTimeoutWarning.INSTANCE, StopTimeoutWarning.INSTANCE,
                    STOP_TIMEOUT_WARNING_AFTER);
            getTimers().startSingleTimer(StopTimeout.INSTANCE, StopTimeout.INSTANCE, entityHandOffTimeout);

            for (ActorRef entity : entities) {
                getContext().watch(entity);
                entity.tell(stopMessage, getSelf());
            }
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(Terminated.class, t -> {
                        remaining.remove(t.actor());
                        if (remaining.isEmpty()) {
                            replyTo.tell(new ShardCoordinator.Internal.ShardStopped(shard), getSelf());
                            getContext().stop(getSelf());
                        }
                    })
                    .match(StopTimeoutWarning.class, ignored -> {
                        String suffix = CoordinatedShutdown.get(getContext().getSystem())
                                .getShutdownReason().isPresent()
                                ? ""
                                : "Waiting additional [" + entityHandOffTimeout.minus(STOP_TIMEOUT_WARNING_AFTER)
                                        + "] before stopping the remaining entities.";
                        log().warning(
                                typeName + ": [" + remaining.size() + "] of the entities in shard [{}] not stopped after [{}]. "
                                        + "Maybe the handOffStopMessage [{}] is not handled? {}",
                                shard,
                                STOP_TIMEOUT_WARNING_AFTER,
                                stopMessage.getClass().getName(),
                                suffix);
                    })
                    .match(StopTimeout.class, ignored -> {
                        log().warning(
                                typeName + ": HandOffStopMessage [{}] is not handled by some of the entities in shard [{}] after [{}], "
                                        + "stopping the remaining [{}] entities.",
                                stopMessage.getClass().getName(),
                                shard,
                                entityHandOffTimeout,
                                remaining.size());
                        getTimers().cancel(StopTimeoutWarning.INSTANCE);
                        for (ActorRef ref : List.copyOf(remaining)) {
                            getContext().stop(ref);
                        }
                    })
                    .build();
        }
    }

    private enum Retry implements DeadLetterSuppression {
        INSTANCE
    }

    private enum RegisterRetry implements DeadLetterSuppression {
        INSTANCE
    }

    private enum GracefulShutdownTimeout {
        INSTANCE
    }

    @InternalApi
    public static Props props(
            String typeName,
            Function<String, Props> entityProps,
            ClusterShardingSettings settings,
            String coordinatorPath,
            MessageExtractor messageExtractor,
            Object handOffStopMessage,
            RememberEntitiesStore.Provider rememberEntitiesProvider) {
        return Props.create(ShardRegion.class, () -> new ShardRegion(
                typeName,
                entityProps,
                settings,
                coordinatorPath,
                messageExtractor,
                handOffStopMessage,
                rememberEntitiesProvider)).withDeploy(Deploy.local);
    }

    @InternalApi
    public static Props proxyProps(
            String typeName,
            ClusterShardingSettings settings,
            String coordinatorPath,
            MessageExtractor messageExtractor) {
        return Props.create(ShardRegion.class, () -> new ShardRegion(
                typeName,
                null,
                settings,
                coordinatorPath,
                messageExtractor,
                null,
                null)).withDeploy(Deploy.local);
    }

    private static final Comparator<Member> AGE_ORDERING = (a, b) -> {
        if (a.isOlderThan(b)) {
            return -1;
        }
        if (b.isOlderThan(a)) {
            return 1;
        }
        return Member.ADDRESS_ORDERING.compare(a.address(), b.address());
    };

    private static final Set<MemberStatus> MEMBER_STATUS_OF_INTEREST =
            Set.of(MemberStatus.Up, MemberStatus.Leaving, MemberStatus.Exiting);

    private final String typeName;
    private final Function<String, Props> entityProps;
    private final ClusterShardingSettings settings;
    private final String coordinatorPath;
    private final MessageExtractor messageExtractor;
    private final Object handOffStopMessage;
    private final RememberEntitiesStore.Provider rememberEntitiesProvider;
    private final Cluster cluster;
    private final String targetDcRole;
    private final ActorRef rememberEntityStarterManager;
    private final Duration initRegistrationDelay;
    private final CompletableFuture<Done> gracefulShutdownProgress = new CompletableFuture<>();

    private NavigableSet<Member> membersByAge = new TreeSet<>(AGE_ORDERING);
    private final Map<ActorRef, Set<String>> regions = new HashMap<>();
    private final Map<String, ActorRef> regionByShard = new HashMap<>();
    private final MessageBufferMap<String> shardBuffers = new MessageBufferMap<>();
    private final Map<String, ActorRef> shards = new HashMap<>();
    private final Map<ActorRef, String> shardsByRef = new HashMap<>();
    private final Set<String> startingShards = new HashSet<>();
    private final Set<ActorRef> handingOff = new HashSet<>();
    private final Set<String> rehostAfterHandOff = new HashSet<>();

    private ActorRef coordinator;
    private int retryCount = 0;
    private Duration nextRegistrationDelay;
    private boolean gracefulShutdownInProgress = false;
    private boolean preparingForShutdown = false;
    private boolean loggedFullBufferWarning = false;

    public ShardRegion(
            String typeName,
            Function<String, Props> entityProps,
            ClusterShardingSettings settings,
            String coordinatorPath,
            MessageExtractor messageExtractor,
            Object handOffStopMessage,
            RememberEntitiesStore.Provider rememberEntitiesProvider) {
        this.typeName = Objects.requireNonNull(typeName, "typeName");
        this.entityProps = entityProps;
        this.settings = Objects.requireNonNull(settings, "settings");
        this.coordinatorPath = Objects.requireNonNull(coordinatorPath, "coordinatorPath");
        this.messageExtractor = Objects.requireNonNull(messageExtractor, "messageExtractor");
        this.handOffStopMessage = handOffStopMessage;
        this.rememberEntitiesProvider = rememberEntitiesProvider;
        this.cluster = Cluster.get(getContext().getSystem());
        this.targetDcRole = ClusterSettings.DcRolePrefix + cluster.settings().SelfDataCenter;
        Duration retryDiv8 = settings.tuningParameters().retryInterval().dividedBy(8);
        this.initRegistrationDelay = retryDiv8.compareTo(Duration.ofMillis(100)) >= 0
                ? retryDiv8
                : Duration.ofMillis(100);
        this.nextRegistrationDelay = this.initRegistrationDelay;

        ActorRef self = getSelf();
        CoordinatedShutdown.get(getContext().getSystem()).addTask(
                CoordinatedShutdown.PhaseClusterShardingShutdownRegion,
                "region-shutdown",
                () -> {
                    if (cluster.isTerminated() || cluster.selfMember().status() == MemberStatus.Down) {
                        return CompletableFuture.completedFuture(Done.done());
                    }
                    self.tell(GracefulShutdown.INSTANCE, ActorRef.noSender);
                    return gracefulShutdownProgress;
                });

        this.rememberEntityStarterManager = (!isProxyOnly() && rememberEntitiesProvider != null)
                ? getContext().actorOf(
                        RememberEntityStarterManager.props(getSelf(), settings),
                        "RememberEntityStarter")
                : getContext().getSystem().deadLetters();
    }

    private boolean isProxyOnly() {
        return entityProps == null;
    }

    @Override
    public void preStart() {
        cluster.subscribe(getSelf(), ClusterEvent.MemberEvent.class);
        Duration retryInterval = settings.tuningParameters().retryInterval();
        getTimers().startTimerWithFixedDelay(Retry.INSTANCE, Retry.INSTANCE, retryInterval);
        startRegistration();
    }

    @Override
    public void postStop() throws Exception {
        try {
            super.postStop();
        } finally {
            log().debug("{}: Region stopped", typeName);
            if (coordinator != null) {
                coordinator.tell(new ShardCoordinator.Internal.RegionStopped(getSelf()), getSelf());
            }
            cluster.unsubscribe(getSelf());
            gracefulShutdownProgress.complete(Done.done());
        }
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Terminated.class, this::receiveTerminated)
                .match(ShardInitialized.class, si -> initializeShard(si.shardId(), getSender()))
                .match(ClusterEvent.CurrentClusterState.class, this::receiveClusterState)
                .match(ClusterEvent.MemberUp.class, m -> addMember(m.member()))
                .match(ClusterEvent.MemberLeft.class, m -> addMember(m.member()))
                .match(ClusterEvent.MemberExited.class, m -> addMember(m.member()))
                .match(ClusterEvent.MemberRemoved.class, this::receiveMemberRemoved)
                .match(ClusterEvent.MemberDowned.class, this::receiveMemberDowned)
                .match(ClusterEvent.MemberPreparingForShutdown.class, ignored -> markPreparingForShutdown())
                .match(ClusterEvent.MemberReadyForShutdown.class, ignored -> markPreparingForShutdown())
                .match(ClusterEvent.MemberEvent.class, ignored -> {
                })
                .match(ShardCoordinator.Internal.CoordinatorMessage.class, this::receiveCoordinatorMessage)
                .match(Retry.class, ignored -> onRetry())
                .match(RegisterRetry.class, ignored -> onRegisterRetry())
                .match(GracefulShutdown.class, ignored -> startGracefulShutdown())
                .match(GracefulShutdownTimeout.class, ignored -> {
                    log().warning(
                            "{}: Graceful shutdown of shard region timed out, region will be stopped. Remaining shards [{}], remaining buffered messages [{}].",
                            typeName,
                            String.join(",", shards.keySet()),
                            shardBuffers.totalSize());
                    getContext().stop(getSelf());
                })
                .match(GetCurrentRegions.class, ignored -> handleGetCurrentRegions())
                .match(GetClusterShardingStats.class, msg -> {
                    if (coordinator != null) {
                        coordinator.forward(msg, getContext());
                    } else {
                        getSender().tell(new ClusterShardingStats(Map.of()), getSelf());
                    }
                })
                .match(GetShardRegionState.class, ignored -> replyToRegionStateQuery(getSender()))
                .match(GetShardRegionStats.class, ignored -> replyToRegionStatsQuery(getSender()))
                .match(GetShardRegionStatus.class,
                        ignored -> getSender().tell(new ShardRegionStatus(typeName, coordinator != null), getSelf()))
                .match(RestartShard.class, rs -> deliverMessage(rs, getSender()))
                .match(StartEntity.class, se -> deliverStartEntity(se, getSender()))
                .match(ShardCoordinator.Internal.CoordinatorCommand.class, this::deliverCoordinatorCommand)
                .match(Object.class, msg -> messageExtractor.entityId(msg) != null,
                        msg -> deliverMessage(msg, getSender()))
                .matchAny(unknownMsg -> log().warning(
                        "{}: Message does not have an extractor defined in shard so it was ignored: {}",
                        typeName, unknownMsg))
                .build();
    }

    private void deliverStartEntity(StartEntity msg, ActorRef snd) {
        deliverMessage(msg, snd);
    }

    private void deliverCoordinatorCommand(ShardCoordinator.Internal.CoordinatorCommand cmd) {
        if (coordinator != null) {
            coordinator.tell(cmd, getSender());
        }
    }

    private void markPreparingForShutdown() {
        if (!preparingForShutdown) {
            log().info("{}. preparing for shutdown", typeName);
            preparingForShutdown = true;
        }
    }

    private boolean matchingCoordinatorRole(Member m) {
        return m.hasRole(targetDcRole)
                && settings.coordinatorSingletonRole().map(m::hasRole).orElse(true);
    }

    private List<Member> coordinatorMembers(NavigableSet<Member> members) {
        List<Member> result = new ArrayList<>();
        List<Member> prefix = new ArrayList<>();
        for (Member m : members) {
            prefix.add(m);
            if (m.status() == MemberStatus.Up) {
                break;
            }
        }
        for (int i = prefix.size() - 1; i >= 0; i--) {
            result.add(prefix.get(i));
        }
        return result;
    }

    private Address coordinatorAddress(ActorRef ref) {
        Address addr = ref.path().address();
        return addr.hasLocalScope() ? cluster.selfAddress() : addr;
    }

    private int candidateRank(ActorRef ref, List<Member> candidates) {
        Address addr = coordinatorAddress(ref);
        for (int i = 0; i < candidates.size(); i++) {
            if (candidates.get(i).address().equals(addr)) {
                return i;
            }
        }
        return -1;
    }

    private boolean needsSuccessorDiscovery(List<Member> candidates) {
        return coordinator != null && !candidates.isEmpty() && candidateRank(coordinator, candidates) != 0;
    }

    private boolean sameCandidates(List<Member> before, List<Member> after) {
        if (before.size() != after.size()) {
            return false;
        }
        for (int i = 0; i < before.size(); i++) {
            Member b = before.get(i);
            Member a = after.get(i);
            if (!b.uniqueAddress().equals(a.uniqueAddress()) || b.status() != a.status()) {
                return false;
            }
        }
        return true;
    }

    private List<Member> registrationTargets() {
        List<Member> candidates = coordinatorMembers(membersByAge);
        if (coordinator == null) {
            return candidates;
        }
        int rank = candidateRank(coordinator, candidates);
        if (rank > 0) {
            return candidates.subList(0, rank);
        }
        if (rank == 0) {
            return List.of();
        }
        return candidates;
    }

    private void changeMembers(NavigableSet<Member> newMembers) {
        Member before = membersByAge.isEmpty() ? null : membersByAge.first();
        Member after = newMembers.isEmpty() ? null : newMembers.first();
        List<Member> beforeCandidates = coordinatorMembers(membersByAge);
        List<Member> afterCandidates = coordinatorMembers(newMembers);
        boolean candidatesChanged = !sameCandidates(beforeCandidates, afterCandidates);
        this.membersByAge = newMembers;
        boolean headChanged = !Objects.equals(before, after);
        if (headChanged && log().isDebugEnabled()) {
            log().debug("{}: Coordinator moved from [{}] to [{}]",
                    typeName,
                    before == null ? "" : before.address(),
                    after == null ? "" : after.address());
        }
        if (coordinator != null) {
            int rank = candidateRank(coordinator, afterCandidates);
            if (rank < 0) {
                if (headChanged || candidatesChanged) {
                    getContext().unwatch(coordinator);
                    coordinator = null;
                    startRegistration();
                }
            } else if (rank == 0) {
                finishRegistration();
            } else if (candidatesChanged) {
                startRegistration();
            }
        } else if (headChanged || candidatesChanged) {
            startRegistration();
        }
    }

    private void receiveClusterState(ClusterEvent.CurrentClusterState state) {
        NavigableSet<Member> next = new TreeSet<>(AGE_ORDERING);
        for (Member m : state.members()) {
            if (MEMBER_STATUS_OF_INTEREST.contains(m.status()) && matchingCoordinatorRole(m)) {
                next.add(m);
            }
        }
        changeMembers(next);
    }

    private void addMember(Member m) {
        if (matchingCoordinatorRole(m) && MEMBER_STATUS_OF_INTEREST.contains(m.status())) {
            NavigableSet<Member> next = new TreeSet<>(AGE_ORDERING);
            for (Member existing : membersByAge) {
                if (!existing.uniqueAddress().equals(m.uniqueAddress())) {
                    next.add(existing);
                }
            }
            next.add(m);
            changeMembers(next);
        }
    }

    private void receiveMemberRemoved(ClusterEvent.MemberRemoved evt) {
        Member m = evt.member();
        if (m.uniqueAddress().equals(cluster.selfUniqueAddress())) {
            getContext().stop(getSelf());
        } else if (matchingCoordinatorRole(m)) {
            NavigableSet<Member> next = new TreeSet<>(AGE_ORDERING);
            for (Member existing : membersByAge) {
                if (!existing.uniqueAddress().equals(m.uniqueAddress())) {
                    next.add(existing);
                }
            }
            changeMembers(next);
        }
    }

    private void receiveMemberDowned(ClusterEvent.MemberDowned evt) {
        if (evt.member().uniqueAddress().equals(cluster.selfUniqueAddress())) {
            log().info("{}: Self downed, stopping ShardRegion [{}]", typeName, getSelf().path());
            getContext().stop(getSelf());
        }
    }

    private void startRegistration() {
        nextRegistrationDelay = initRegistrationDelay;
        register();
        scheduleNextRegistration();
    }

    private void scheduleNextRegistration() {
        Duration retryInterval = settings.tuningParameters().retryInterval();
        if (nextRegistrationDelay.compareTo(retryInterval) < 0) {
            getTimers().startSingleTimer(RegisterRetry.INSTANCE, RegisterRetry.INSTANCE, nextRegistrationDelay);
            nextRegistrationDelay = nextRegistrationDelay.multipliedBy(2);
        }
    }

    private void finishRegistration() {
        getTimers().cancel(RegisterRetry.INSTANCE);
    }

    private void register() {
        List<Member> targets = registrationTargets();
        Object regMsg = isProxyOnly()
                ? new ShardCoordinator.Internal.RegisterProxy(getSelf())
                : new ShardCoordinator.Internal.Register(getSelf());
        List<ActorSelection> selections = new ArrayList<>();
        for (Member m : targets) {
            ActorSelection sel = getContext().actorSelection(m.address() + coordinatorPath);
            selections.add(sel);
            sel.tell(regMsg, getSelf());
        }
        if (shardBuffers.nonEmpty() && retryCount >= 5) {
            if (!targets.isEmpty()) {
                Member target = targets.getFirst();
                String coordMsg = cluster.state().unreachable().contains(target)
                        ? "Coordinator [" + target + "] is unreachable."
                        : "Coordinator [" + target + "] is reachable.";
                int bufferSize = shardBuffers.totalSize();
                if (bufferSize > 0) {
                    log().warning(
                            "{}: Trying to register to coordinator at [{}], but no acknowledgement. Total [{}] buffered messages. [{}]",
                            typeName,
                            selections.stream().map(Object::toString).collect(Collectors.joining(", ")),
                            bufferSize,
                            coordMsg);
                } else {
                    log().debug(
                            "{}: Trying to register to coordinator at [{}], but no acknowledgement. No buffered messages yet. [{}]",
                            typeName,
                            selections.stream().map(Object::toString).collect(Collectors.joining(", ")),
                            coordMsg);
                }
            } else if (coordinator == null) {
                boolean partOfCluster = cluster.selfMember().status() != MemberStatus.Removed;
                String possibleReason = partOfCluster
                        ? "Has Cluster Sharding been started on every node and nodes been configured with the correct role(s)?"
                        : "Probably, no seed-nodes configured and manual cluster or bootstrap join not performed?";
                int bufferSize = shardBuffers.totalSize();
                if (bufferSize > 0) {
                    log().warning("{}: No coordinator found to register. {} Total [{}] buffered messages.",
                            typeName, possibleReason, bufferSize);
                } else {
                    log().debug("{}: No coordinator found to register. {} No buffered messages yet.",
                            typeName, possibleReason);
                }
            }
        }
    }

    private void onRetry() {
        if (shardBuffers.nonEmpty()) {
            retryCount++;
        }
        if (coordinator == null) {
            register();
        } else {
            tryRequestShardBufferHomes();
            if (needsSuccessorDiscovery(coordinatorMembers(membersByAge))) {
                register();
            }
        }
        sendGracefulShutdownToCoordinatorIfInProgress();
        tryCompleteGracefulShutdownIfInProgress();
    }

    private void onRegisterRetry() {
        if (coordinator == null || needsSuccessorDiscovery(coordinatorMembers(membersByAge))) {
            register();
            scheduleNextRegistration();
        }
    }

    private void tryRequestShardBufferHomes() {
        if (coordinator == null) {
            return;
        }
        List<String> bufferedShards = new ArrayList<>();
        int[] total = new int[1];
        shardBuffers.forEach((shard, buf) -> {
            total[0] += buf.size();
            bufferedShards.add(shard);
            log().debug(
                    "{}: Requesting shard home for [{}] from coordinator at [{}]. [{}] buffered messages.",
                    typeName, shard, coordinator, buf.size());
            coordinator.tell(new ShardCoordinator.Internal.GetShardHome(shard), getSelf());
        });
        if (retryCount >= 5 && retryCount % 5 == 0 && log().isWarningEnabled()) {
            bufferedShards.sort(Comparator.naturalOrder());
            log().warning(
                    "{}: Requested shard homes [{}] from coordinator at [{}]. [{}] total buffered messages.",
                    typeName, String.join(",", bufferedShards), coordinator, total[0]);
        }
    }

    private void receiveCoordinatorMessage(ShardCoordinator.Internal.CoordinatorMessage msg) {
        switch (msg) {
            case ShardCoordinator.Internal.HostShard hs -> receiveHostShard(hs);
            case ShardCoordinator.Internal.ShardHome sh -> assignShardHome(sh.shard(), sh.ref());
            case ShardCoordinator.Internal.ShardHomes homes -> receiveShardHomes(homes);
            case ShardCoordinator.Internal.RegisterAck ack -> receiveRegisterAck(ack);
            case ShardCoordinator.Internal.BeginHandOff bho -> receiveBeginHandOff(bho);
            case ShardCoordinator.Internal.HandOff ho -> receiveHandOff(ho);
            default -> unhandled(msg);
        }
    }

    private void receiveRegisterAck(ShardCoordinator.Internal.RegisterAck ack) {
        ActorRef coord = ack.coordinator();
        List<Member> candidates = coordinatorMembers(membersByAge);
        int incomingRank = candidateRank(coord, candidates);
        boolean accept;
        if (coordinator == null) {
            accept = candidates.isEmpty() || incomingRank >= 0;
        } else if (coordinator.equals(coord)) {
            accept = candidates.isEmpty() || incomingRank >= 0;
        } else if (candidates.isEmpty()) {
            accept = true;
        } else if (incomingRank < 0) {
            accept = false;
        } else {
            int currentRank = candidateRank(coordinator, candidates);
            accept = currentRank < 0 || incomingRank <= currentRank;
        }
        if (accept) {
            if (coordinator != null && !coordinator.equals(coord)) {
                getContext().unwatch(coordinator);
            }
            getContext().watch(coord);
            coordinator = coord;
            if (!needsSuccessorDiscovery(candidates)) {
                finishRegistration();
            }
            tryRequestShardBufferHomes();
        } else if (log().isDebugEnabled()) {
            log().debug("{}: Ignoring stale RegisterAck from [{}] while coordinator is [{}]",
                    typeName, coord, coordinator);
        }
    }

    private void receiveShardHomes(ShardCoordinator.Internal.ShardHomes homes) {
        if (log().isDebugEnabled()) {
            log().debug("Got shard homes for regions [{}]",
                    homes.homes().keySet().stream().map(Object::toString).collect(Collectors.joining(", ")));
        }
        for (Map.Entry<ActorRef, List<String>> entry : homes.homes().entrySet()) {
            ActorRef region = entry.getKey();
            for (String shardId : entry.getValue()) {
                assignShardHome(shardId, region);
            }
        }
    }

    private void assignShardHome(String shardId, ActorRef region) {
        log().debug("{}: Shard [{}] located at [{}]", typeName, shardId, region);
        ActorRef existing = regionByShard.get(shardId);
        if (existing != null && existing.equals(getSelf()) && !region.equals(getSelf())) {
            throw new IllegalStateException(
                    typeName + ": Unexpected change of shard [" + shardId + "] from self to [" + region + "]");
        }
        regionByShard.put(shardId, region);
        regions.computeIfAbsent(region, k -> new HashSet<>()).add(shardId);
        if (!region.equals(getSelf())) {
            getContext().watch(region);
        }
        if (region.equals(getSelf())) {
            getShard(shardId).ifPresent(shard -> deliverBufferedMessages(shardId, shard));
        } else {
            deliverBufferedMessages(shardId, region);
        }
    }

    private void receiveHostShard(ShardCoordinator.Internal.HostShard msg) {
        String shardId = msg.shard();
        if (gracefulShutdownInProgress) {
            log().debug("{}: Ignoring Host Shard request for [{}] as region is shutting down", typeName, shardId);
            sendGracefulShutdownToCoordinatorIfInProgress();
            return;
        }
        log().debug("{}: Host Shard [{}]", typeName, shardId);
        regionByShard.put(shardId, getSelf());
        regions.computeIfAbsent(getSelf(), k -> new HashSet<>()).add(shardId);
        ActorRef current = shards.get(shardId);
        if (current != null && handingOff.contains(current)) {
            rehostAfterHandOff.add(shardId);
        }
        getShard(shardId);
        getSender().tell(new ShardCoordinator.Internal.ShardStarted(shardId), getSelf());
    }

    private Optional<ActorRef> getShard(String shardId) {
        if (startingShards.contains(shardId)) {
            return Optional.empty();
        }
        ActorRef existing = shards.get(shardId);
        if (existing != null) {
            return handingOff.contains(existing) ? Optional.empty() : Optional.of(existing);
        }
        if (isProxyOnly()) {
            throw new IllegalStateException("Shard must not be allocated to a proxy only ShardRegion");
        }
        if (!shardsByRef.containsValue(shardId)) {
            log().debug("{}: Starting shard [{}] in region", typeName, shardId);
            String childName = URLEncoder.encode(shardId, StandardCharsets.UTF_8);
            ActorRef shard = getContext().watch(getContext().actorOf(
                    Shard.props(
                            typeName,
                            shardId,
                            entityProps,
                            settings,
                            messageExtractor,
                            handOffStopMessage,
                            rememberEntitiesProvider,
                            rememberEntityStarterManager)
                            .withDispatcher(getContext().props().dispatcher()),
                    childName));
            shardsByRef.put(shard, shardId);
            shards.put(shardId, shard);
            startingShards.add(shardId);
        }
        return Optional.empty();
    }

    private void initializeShard(String id, ActorRef shard) {
        if (shard.equals(shards.get(id)) && !handingOff.contains(shard)) {
            log().debug("{}: Shard was initialized [{}]", typeName, id);
            startingShards.remove(id);
            deliverBufferedMessages(id, shard);
        }
    }

    private void receiveBeginHandOff(ShardCoordinator.Internal.BeginHandOff msg) {
        String shardId = msg.shard();
        log().debug("{}: BeginHandOff shard [{}]", typeName, shardId);
        if (preparingForShutdown) {
            log().debug("{}: Ignoring begin handoff of shard [{}] as preparing to shutdown", typeName, shardId);
            return;
        }
        rehostAfterHandOff.remove(shardId);
        ActorRef currentRegion = regionByShard.remove(shardId);
        if (currentRegion != null) {
            Set<String> set = regions.get(currentRegion);
            if (set != null) {
                set.remove(shardId);
                if (set.isEmpty()) {
                    regions.remove(currentRegion);
                }
            }
        }
        getSender().tell(new ShardCoordinator.Internal.BeginHandOffAck(shardId), getSelf());
    }

    private void receiveHandOff(ShardCoordinator.Internal.HandOff msg) {
        String shardId = msg.shard();
        log().debug("{}: HandOff shard [{}]", typeName, shardId);
        rehostAfterHandOff.remove(shardId);
        if (shardBuffers.contains(shardId)) {
            int dropped = shardBuffers.drop(
                    shardId,
                    "Avoiding reordering of buffered messages at shard handoff",
                    getContext().getSystem().deadLetters());
            if (dropped > 0) {
                log().warning(
                        "{}: Dropping [{}] buffered messages to shard [{}] during hand off to avoid re-ordering",
                        typeName, dropped, shardId);
            }
            loggedFullBufferWarning = false;
        }
        ActorRef shard = shards.get(shardId);
        if (shard != null) {
            handingOff.add(shard);
            shard.forward(msg, getContext());
        } else {
            getSender().tell(new ShardCoordinator.Internal.ShardStopped(shardId), getSelf());
        }
    }

    private void receiveTerminated(Terminated t) {
        ActorRef ref = t.actor();
        if (ref.equals(coordinator)) {
            coordinator = null;
            startRegistration();
            return;
        }
        if (regions.containsKey(ref)) {
            Set<String> lostShards = regions.remove(ref);
            if (lostShards != null) {
                for (String shardId : lostShards) {
                    regionByShard.remove(shardId);
                }
                if (log().isDebugEnabled()) {
                    if (lostShards.size() > 0) {
                        log().debug("{}: Region [{}] terminated with [{}] shards", typeName, ref, lostShards.size());
                    }
                }
            }
            return;
        }
        String shardId = shardsByRef.remove(ref);
        if (shardId != null) {
            shards.remove(shardId);
            startingShards.remove(shardId);
            if (handingOff.remove(ref)) {
                boolean rehost = rehostAfterHandOff.remove(shardId);
                log().debug("{}: Shard [{}] handoff complete", typeName, shardId);
                if (!gracefulShutdownInProgress
                        && getSelf().equals(regionByShard.get(shardId))
                        && (shardBuffers.contains(shardId) || rehost)) {
                    getShard(shardId);
                }
            } else {
                log().debug("{}: Shard [{}] terminated while not being handed off", typeName, shardId);
                if (settings.rememberEntities()) {
                    getContext().getSystem().scheduler().scheduleOnce(
                            settings.tuningParameters().shardFailureBackoff(),
                            getSelf(),
                            new RestartShard(shardId),
                            getContext().getDispatcher(),
                            getSelf());
                }
            }
            tryCompleteGracefulShutdownIfInProgress();
        }
    }

    private void startGracefulShutdown() {
        if (preparingForShutdown) {
            log().debug(
                    "{}: Skipping graceful shutdown of region and all its shards as cluster is preparing for shutdown",
                    typeName);
            gracefulShutdownProgress.complete(Done.done());
            getContext().stop(getSelf());
            return;
        }
        log().debug("{}: Starting graceful shutdown of region and all its shards", typeName);
        CoordinatedShutdown coordShutdown = CoordinatedShutdown.get(getContext().getSystem());
        if (coordShutdown.getShutdownReason().isPresent()) {
            Duration timeout = coordShutdown.timeout(CoordinatedShutdown.PhaseClusterShardingShutdownRegion)
                    .minusSeconds(1);
            if (!timeout.isZero() && !timeout.isNegative()) {
                getTimers().startSingleTimer(GracefulShutdownTimeout.INSTANCE, GracefulShutdownTimeout.INSTANCE, timeout);
            }
        }
        gracefulShutdownInProgress = true;
        sendGracefulShutdownToCoordinatorIfInProgress();
        tryCompleteGracefulShutdownIfInProgress();
    }

    private void sendGracefulShutdownToCoordinatorIfInProgress() {
        if (gracefulShutdownInProgress && coordinator != null) {
            coordinator.tell(new ShardCoordinator.Internal.GracefulShutdownReq(getSelf()), getSelf());
        }
    }

    private void tryCompleteGracefulShutdownIfInProgress() {
        if (gracefulShutdownInProgress && shards.isEmpty() && shardBuffers.isEmpty()) {
            log().debug("{}: Completed graceful shutdown of region.", typeName);
            getContext().stop(getSelf());
        }
    }

    private void handleGetCurrentRegions() {
        if (coordinator != null) {
            coordinator.forward(GetCurrentRegions.INSTANCE, getContext());
        } else {
            getSender().tell(new CurrentRegions(Set.of()), getSelf());
        }
    }

    private void replyToRegionStateQuery(ActorRef ref) {
        queryShards(shards, Shard.GetCurrentShardState.INSTANCE, Shard.CurrentShardState.class)
                .thenAccept(qr -> {
                    Set<ShardState> states = new HashSet<>();
                    for (Shard.CurrentShardState st : qr.responses()) {
                        states.add(new ShardState(st.shardId(), st.entityIds()));
                    }
                    ref.tell(new CurrentShardRegionState(Set.copyOf(states), qr.failed()), getSelf());
                });
    }

    private void replyToRegionStatsQuery(ActorRef ref) {
        queryShards(shards, Shard.GetShardStats.INSTANCE, Shard.ShardStats.class)
                .thenAccept(qr -> {
                    Map<String, Integer> map = new HashMap<>();
                    for (Shard.ShardStats st : qr.responses()) {
                        map.put(st.shardId(), st.entityCount());
                    }
                    ref.tell(new ShardRegionStats(Map.copyOf(map), qr.failed()), getSelf());
                });
    }

    private <T> CompletableFuture<ShardingQueries.ShardsQueryResult<T>> queryShards(
            Map<String, ActorRef> targetShards,
            Object msg,
            Class<T> responseType) {
        Duration timeout = settings.shardRegionQueryTimeout();
        int total = this.shards.size();
        List<Map.Entry<String, ActorRef>> entries = new ArrayList<>(targetShards.entrySet());
        List<CompletableFuture<Map.Entry<String, Optional<T>>>> futures = new ArrayList<>(entries.size());
        for (Map.Entry<String, ActorRef> entry : entries) {
            String shardId = entry.getKey();
            ActorRef shard = entry.getValue();
            CompletableFuture<Map.Entry<String, Optional<T>>> f = Patterns.ask(shard, msg, timeout)
                    .toCompletableFuture()
                    .handle((resp, err) -> {
                        if (err == null && responseType.isInstance(resp)) {
                            return Map.entry(shardId, Optional.of(responseType.cast(resp)));
                        }
                        return Map.entry(shardId, Optional.<T>empty());
                    });
            futures.add(f);
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> {
                    Set<String> failed = new HashSet<>();
                    List<T> responses = new ArrayList<>();
                    for (var f : futures) {
                        var pair = f.join();
                        if (pair.getValue().isPresent()) {
                            responses.add(pair.getValue().get());
                        } else {
                            failed.add(pair.getKey());
                        }
                    }
                    ShardingQueries.ShardsQueryResult<T> qr =
                            new ShardingQueries.ShardsQueryResult<>(Set.copyOf(failed), List.copyOf(responses), total, timeout);
                    if (!qr.failed().isEmpty()) {
                        log().warning("{}: {}", typeName, qr);
                    }
                    return qr;
                });
    }

    private void deliverMessage(Object msg, ActorRef snd) {
        if (msg instanceof RestartShard rs) {
            String shardId = rs.shardId();
            ActorRef region = regionByShard.get(shardId);
            if (region != null) {
                if (region.equals(getSelf()) && !isProxyOnly()) {
                    getShard(shardId);
                }
            } else {
                if (!shardBuffers.contains(shardId)) {
                    log().debug("{}: Request shard [{}] home. Coordinator [{}]", typeName, shardId, coordinator);
                    if (coordinator != null) {
                        coordinator.tell(new ShardCoordinator.Internal.GetShardHome(shardId), getSelf());
                    }
                }
                MessageBuffer buf = shardBuffers.getOrEmpty(shardId);
                log().debug("{}: Buffer message for shard [{}]. Total [{}] buffered messages.",
                        typeName, shardId, buf.size() + 1);
                shardBuffers.append(shardId, msg, snd);
            }
            return;
        }

        String shardId = messageExtractor.shardId(msg);
        if (shardId == null || shardId.isEmpty()) {
            log().warning("{}: Shard must not be empty, dropping message [{}]", typeName, msg.getClass().getName());
            getContext().getSystem().deadLetters().tell(msg, snd);
            return;
        }
        ActorRef region = regionByShard.get(shardId);
        if (region == null) {
            if (!shardBuffers.contains(shardId)) {
                log().debug("{}: Request shard [{}] home. Coordinator [{}]", typeName, shardId, coordinator);
                if (coordinator != null) {
                    coordinator.tell(new ShardCoordinator.Internal.GetShardHome(shardId), getSelf());
                }
            }
            bufferMessage(shardId, msg, snd);
            return;
        }
        if (region.equals(getSelf())) {
            Optional<ActorRef> maybeShard = getShard(shardId);
            if (maybeShard.isPresent()) {
                ActorRef shard = maybeShard.get();
                if (shardBuffers.contains(shardId)) {
                    bufferMessage(shardId, msg, snd);
                    deliverBufferedMessages(shardId, shard);
                } else {
                    shard.tell(msg, snd);
                }
            } else {
                bufferMessage(shardId, msg, snd);
            }
        } else {
            region.tell(msg, snd);
        }
    }

    private void bufferMessage(String shardId, Object msg, ActorRef sender) {
        int maxBuffer = settings.tuningParameters().bufferSize();
        int totBufSize = shardBuffers.totalSize();
        if (totBufSize >= maxBuffer) {
            if (loggedFullBufferWarning) {
                log().debug("{}: Buffer is full, dropping message for shard [{}]", typeName, shardId);
            } else {
                log().warning("{}: Buffer is full, dropping message for shard [{}]", typeName, shardId);
                loggedFullBufferWarning = true;
            }
            getContext().getSystem().deadLetters().tell(msg, sender);
            return;
        }
        shardBuffers.append(shardId, msg, sender);
        int tot = totBufSize + 1;
        int step = Math.max(1, maxBuffer / 10);
        if (tot % step == 0) {
            String logMsg = typeName + ": ShardRegion is using [" + (100.0 * tot / maxBuffer)
                    + " %] of its buffer capacity.";
            if (tot <= maxBuffer / 2) {
                log().info(logMsg);
            } else {
                log().warning(logMsg
                        + " The coordinator might not be available. You might want to check cluster membership status.");
            }
        }
    }

    private void deliverBufferedMessages(String shardId, ActorRef receiver) {
        if (shardBuffers.contains(shardId)) {
            MessageBuffer buf = shardBuffers.getOrEmpty(shardId);
            log().debug("{}: Deliver [{}] buffered messages for shard [{}]", typeName, buf.size(), shardId);
            buf.forEach((msg, snd) -> {
                if (msg instanceof RestartShard && !receiver.equals(getSelf())) {
                    log().debug("{}: Dropping buffered message {}, these are only processed by a local ShardRegion.",
                            typeName, msg);
                } else {
                    receiver.tell(msg, snd);
                }
            });
            shardBuffers.remove(shardId);
        }
        loggedFullBufferWarning = false;
        retryCount = 0;
    }
}
