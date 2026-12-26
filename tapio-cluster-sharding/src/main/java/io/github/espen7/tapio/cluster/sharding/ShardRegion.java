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

import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.AbstractLoggingActorWithTimers;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.CoordinatedShutdown;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.Dropped;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.MemberStatus;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntitiesStore;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntityStarterManager;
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
import java.util.function.Function;

/**
 * 分片区域 Actor，负责在集群节点间按分片路由消息与托管本地 {@link Shard}。
 */
public final class ShardRegion extends AbstractLoggingActor {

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

    /**
     * 实体向所属 {@link Shard} 发送的钝化请求。
     */
    public record Passivate(Object stopMessage) implements Serializable {
    }

    /**
     * 显式启动指定实体（即使尚未发送业务消息）。
     */
    public record StartEntity(String entityId) implements ClusterShardingSerializable {
    }

    /**
     * {@link StartEntity} 的确认响应。
     */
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

    /** 本地 ShardRegion 状态响应。 */
    public record CurrentShardRegionState(Set<ShardState> shards) {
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

    private enum RegisterTick implements DeadLetterSuppression {
        INSTANCE
    }

    private enum RetryTick implements DeadLetterSuppression {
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

    private final String typeName;
    private final Function<String, Props> entityProps;
    private final ClusterShardingSettings settings;
    private final String coordinatorPath;
    private final MessageExtractor messageExtractor;
    private final Object handOffStopMessage;
    private final RememberEntitiesStore.Provider rememberEntitiesProvider;
    private final Cluster cluster;
    private final ActorRef rememberEntityStarterManager;

    private final NavigableSet<Member> membersByAge = new TreeSet<>(AGE_ORDERING);
    private final Map<ActorRef, Set<String>> regions = new HashMap<>();
    private final Map<String, ActorRef> regionByShard = new HashMap<>();
    private final MessageBufferMap<String> shardBuffers = new MessageBufferMap<>();
    private final Map<String, ActorRef> shards = new HashMap<>();
    private final Map<ActorRef, String> shardsByRef = new HashMap<>();
    private final Set<String> startingShards = new HashSet<>();
    private final Set<ActorRef> handingOff = new HashSet<>();

    private ActorRef coordinator;
    private Cancellable retryTask;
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
        this.rememberEntityStarterManager = (!isProxyOnly() && rememberEntitiesProvider != null)
                ? getContext().actorOf(
                        RememberEntityStarterManager.props(getSelf(), settings),
                        "RememberEntityStarterManager")
                : null;
    }

    private boolean isProxyOnly() {
        return entityProps == null;
    }

    @Override
    public void preStart() {
        cluster.subscribe(getSelf(), ClusterEvent.MemberEvent.class);
        Duration retryInterval = settings.tuningParameters().retryInterval();
        retryTask = getContext().getSystem().scheduler().scheduleWithFixedDelay(
                retryInterval,
                retryInterval,
                getSelf(),
                RetryTick.INSTANCE,
                getContext().getDispatcher(),
                getSelf());
    }

    @Override
    public void postStop() {
        if (retryTask != null) {
            retryTask.cancel();
        }
        cluster.unsubscribe(getSelf());
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ClusterEvent.CurrentClusterState.class, this::receiveInitialState)
                .match(ClusterEvent.MemberUp.class, m -> addMember(m.member()))
                .match(ClusterEvent.MemberRemoved.class, m -> removeMember(m.member()))
                .match(ClusterEvent.MemberPreparingForShutdown.class, ignored -> markPreparingForShutdown())
                .match(ClusterEvent.MemberReadyForShutdown.class, ignored -> markPreparingForShutdown())
                .match(ClusterEvent.MemberEvent.class, ignored -> {
                })
                .match(ShardInitialized.class, si -> initializeShard(si.shardId(), getSender()))
                .match(RegisterTick.class, ignored -> register())
                .match(RetryTick.class, ignored -> onRetryTick())
                .match(ShardCoordinator.Internal.RegisterAck.class, this::receiveRegisterAck)
                .match(ShardCoordinator.Internal.ShardHome.class, this::receiveShardHome)
                .match(ShardCoordinator.Internal.ShardHomes.class, this::receiveShardHomes)
                .match(ShardCoordinator.Internal.HostShard.class, this::receiveHostShard)
                .match(ShardCoordinator.Internal.BeginHandOff.class, this::receiveBeginHandOff)
                .match(ShardCoordinator.Internal.HandOff.class, this::receiveHandOff)
                .match(ShardCoordinator.Internal.ShardStopped.class, ignored -> {
                })
                .match(Terminated.class, this::receiveTerminated)
                .match(GracefulShutdown.class, ignored -> startGracefulShutdown())
                .match(GetCurrentRegions.class, ignored -> handleGetCurrentRegions())
                .match(GetShardRegionStats.class, ignored -> handleGetShardRegionStats())
                .match(GetClusterShardingStats.class, msg -> {
                    if (coordinator != null) {
                        coordinator.forward(msg, getContext());
                    } else {
                        getSender().tell(new ClusterShardingStats(Map.of()), getSelf());
                    }
                })
                .match(RestartShard.class, this::deliverMessage)
                .matchAny(this::deliverMessage)
                .build();
    }

    private void markPreparingForShutdown() {
        if (!preparingForShutdown) {
            log().info("{}. preparing for shutdown", typeName);
            preparingForShutdown = true;
        }
    }

    private void receiveInitialState(ClusterEvent.CurrentClusterState state) {
        membersByAge.clear();
        for (Member m : state.members()) {
            if (isEligibleMember(m)) {
                membersByAge.add(m);
            }
        }
        if (coordinator == null) {
            register();
        }
    }

    private void addMember(Member m) {
        if (isEligibleMember(m)) {
            membersByAge.add(m);
            if (coordinator == null) {
                register();
            }
        }
    }

    private void removeMember(Member m) {
        membersByAge.remove(m);
        for (ActorRef region : List.copyOf(regions.keySet())) {
            Address addr = region.path().address();
            if (addr.equals(m.address())) {
                dropRegion(region);
            }
        }
        if (coordinator != null && coordinator.path().address().equals(m.address())) {
            coordinator = null;
            register();
        }
    }

    private boolean isEligibleMember(Member m) {
        if (m.status() != MemberStatus.Up && m.status() != MemberStatus.WeaklyUp) {
            return false;
        }
        return settings.role().map(m::hasRole).orElse(true);
    }

    private void register() {
        if (coordinator != null || membersByAge.isEmpty()) {
            return;
        }
        Member oldest = membersByAge.first();
        Object regMsg = isProxyOnly()
                ? new ShardCoordinator.Internal.RegisterProxy(getSelf())
                : new ShardCoordinator.Internal.Register(getSelf());
        Address targetAddr = oldest.address();
        String fullPath = targetAddr.equals(cluster.selfAddress())
                ? coordinatorPath
                : targetAddr + coordinatorPath;
        getContext().actorSelection(fullPath).tell(regMsg, getSelf());
    }

    private void onRetryTick() {
        if (coordinator == null) {
            register();
        } else if (shardBuffers.nonEmpty()) {
            List<String> shardsToRequest = new ArrayList<>();
            shardBuffers.forEach((shardId, buf) -> {
                if (!regionByShard.containsKey(shardId)) {
                    shardsToRequest.add(shardId);
                }
            });
            for (String shardId : shardsToRequest) {
                coordinator.tell(new ShardCoordinator.Internal.GetShardHome(shardId), getSelf());
            }
        }
    }

    private void receiveRegisterAck(ShardCoordinator.Internal.RegisterAck ack) {
        if (coordinator != null && coordinator.equals(ack.coordinator())) {
            return;
        }
        coordinator = ack.coordinator();
        getContext().watch(coordinator);
        if (shardBuffers.nonEmpty()) {
            List<String> shardsToRequest = new ArrayList<>();
            shardBuffers.forEach((shardId, buf) -> {
                if (!regionByShard.containsKey(shardId)) {
                    shardsToRequest.add(shardId);
                }
            });
            for (String shardId : shardsToRequest) {
                coordinator.tell(new ShardCoordinator.Internal.GetShardHome(shardId), getSelf());
            }
        }
    }

    private void receiveShardHomes(ShardCoordinator.Internal.ShardHomes homes) {
        for (Map.Entry<ActorRef, List<String>> entry : homes.homes().entrySet()) {
            ActorRef region = entry.getKey();
            for (String shardId : entry.getValue()) {
                assignShardHome(shardId, region);
            }
        }
    }

    private void receiveShardHome(ShardCoordinator.Internal.ShardHome home) {
        assignShardHome(home.shard(), home.ref());
    }

    private void assignShardHome(String shardId, ActorRef region) {
        ActorRef previous = regionByShard.put(shardId, region);
        if (previous != null && !previous.equals(region)) {
            Set<String> prevShards = regions.get(previous);
            if (prevShards != null) {
                prevShards.remove(shardId);
            }
        }
        regions.computeIfAbsent(region, k -> {
            if (!k.equals(getSelf())) {
                getContext().watch(k);
            }
            return new HashSet<>();
        }).add(shardId);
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
            return;
        }
        if (!isProxyOnly()) {
            regionByShard.put(shardId, getSelf());
            regions.computeIfAbsent(getSelf(), k -> new HashSet<>()).add(shardId);
            getShard(shardId);
        }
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
        if (preparingForShutdown) {
            log().debug("{}: Ignoring begin handoff of shard [{}] as preparing to shutdown", typeName, shardId);
            return;
        }
        ActorRef currentRegion = regionByShard.remove(shardId);
        if (currentRegion != null) {
            Set<String> set = regions.get(currentRegion);
            if (set != null) {
                set.remove(shardId);
            }
        }
        getSender().tell(new ShardCoordinator.Internal.BeginHandOffAck(shardId), getSelf());
    }

    private void receiveHandOff(ShardCoordinator.Internal.HandOff msg) {
        String shardId = msg.shard();
        log().debug("{}: HandOff shard [{}]", typeName, shardId);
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
            register();
            return;
        }
        String shardId = shardsByRef.remove(ref);
        if (shardId != null) {
            shards.remove(shardId);
            startingShards.remove(shardId);
            if (handingOff.remove(ref)) {
                log().debug("{}: Shard [{}] handoff complete", typeName, shardId);
                if (!gracefulShutdownInProgress
                        && getSelf().equals(regionByShard.get(shardId))
                        && shardBuffers.contains(shardId)) {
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
            if (gracefulShutdownInProgress && shards.isEmpty() && shardBuffers.isEmpty()) {
                log().debug("{}: Completed graceful shutdown of region.", typeName);
                getContext().stop(getSelf());
            }
            return;
        }
        dropRegion(ref);
    }

    private void dropRegion(ActorRef region) {
        Set<String> lostShards = regions.remove(region);
        if (lostShards != null) {
            for (String shardId : lostShards) {
                regionByShard.remove(shardId, region);
            }
        }
    }

    private void startGracefulShutdown() {
        if (preparingForShutdown) {
            log().debug(
                    "{}: Skipping graceful shutdown of region and all its shards as cluster is preparing for shutdown",
                    typeName);
            getContext().stop(getSelf());
            return;
        }
        gracefulShutdownInProgress = true;
        if (shards.isEmpty() && shardBuffers.isEmpty()) {
            getContext().stop(getSelf());
            return;
        }
        ActorRef replyTo = coordinator != null ? coordinator : getSelf();
        for (ActorRef shard : List.copyOf(shards.values())) {
            handingOff.add(shard);
            shard.tell(new ShardCoordinator.Internal.HandOff(shardsByRef.get(shard)), replyTo);
        }
    }

    private void handleGetCurrentRegions() {
        Set<Address> addrs = new HashSet<>();
        for (ActorRef r : regions.keySet()) {
            Address addr = r.path().address();
            addrs.add(addr.host() == null ? cluster.selfAddress() : addr);
        }
        getSender().tell(new CurrentRegions(addrs), getSelf());
    }

    private void handleGetShardRegionStats() {
        Map<String, Integer> stats = new HashMap<>();
        for (String shardId : shards.keySet()) {
            stats.put(shardId, 1);
        }
        getSender().tell(new ShardRegionStats(stats, Set.of()), getSelf());
    }

    private void deliverMessage(Object msg) {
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
                shardBuffers.append(shardId, msg, getSender());
            }
            return;
        }

        String shardId = messageExtractor.shardId(msg);
        if (shardId == null || shardId.isEmpty()) {
            unhandled(msg);
            return;
        }
        ActorRef region = regionByShard.get(shardId);
        if (region == null) {
            if (!shardBuffers.contains(shardId)) {
                log().debug("{}: Request shard [{}] home. Coordinator [{}]", typeName, shardId, coordinator);
                if (coordinator != null) {
                    coordinator.tell(new ShardCoordinator.Internal.GetShardHome(shardId), getSelf());
                } else {
                    register();
                }
            }
            bufferMessage(shardId, msg, getSender());
            return;
        }
        if (region.equals(getSelf()) && !isProxyOnly()) {
            Optional<ActorRef> maybeShard = getShard(shardId);
            if (maybeShard.isPresent() && !handingOff.contains(maybeShard.get())) {
                ActorRef shard = maybeShard.get();
                if (shardBuffers.contains(shardId)) {
                    bufferMessage(shardId, msg, getSender());
                    deliverBufferedMessages(shardId, shard);
                } else {
                    shard.tell(msg, getSender());
                }
            } else {
                bufferMessage(shardId, msg, getSender());
            }
        } else {
            region.tell(msg, getSender());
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
            getContext().getSystem().deadLetters().tell(
                    new Dropped(msg, "Buffer for [" + shardId + "] is full", sender, getSelf()), ActorRef.noSender);
            return;
        }
        shardBuffers.append(shardId, msg, sender);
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
    }
}
