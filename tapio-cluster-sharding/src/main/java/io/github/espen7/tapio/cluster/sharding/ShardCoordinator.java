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

import io.github.espen7.tapio.actor.AbstractLoggingActorWithTimers;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.annotation.InternalStableApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.MemberStatus;
import io.github.espen7.tapio.cluster.sharding.internal.AbstractLeastShardAllocationStrategy;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntitiesStore;
import io.github.espen7.tapio.pattern.AskTimeoutException;
import io.github.espen7.tapio.pattern.Patterns;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/**
 * 集群分片协调器抽象基类，负责维护分片与 Region 的分配映射并驱动再平衡与优雅下线。
 */
public abstract class ShardCoordinator extends AbstractLoggingActorWithTimers {

    private static final CompletionStage<Set<String>> EMPTY_REBALANCE_RESULT =
            CompletableFuture.completedFuture(Set.of());

    /**
     * 基于阈值与最大并发数的旧版最少分片分配策略。
     */
    public static class LeastShardAllocationStrategy
            extends AbstractLeastShardAllocationStrategy
            implements Serializable {

        private final int rebalanceThreshold;
        private final int maxSimultaneousRebalance;

        /**
         * 使用再平衡阈值与最大并发数构造策略。
         *
         * @param rebalanceThreshold 触发再平衡的最大/最小分片数差值阈值
         * @param maxSimultaneousRebalance 最大同时再平衡分片数
         */
        public LeastShardAllocationStrategy(int rebalanceThreshold, int maxSimultaneousRebalance) {
            this.rebalanceThreshold = rebalanceThreshold;
            this.maxSimultaneousRebalance = maxSimultaneousRebalance;
        }

        @Override
        public CompletionStage<Set<String>> rebalance(
                Map<ActorRef, List<String>> currentShardAllocations,
                Set<String> rebalanceInProgress) {
            if (rebalanceInProgress.size() >= maxSimultaneousRebalance) {
                return EMPTY_REBALANCE_RESULT;
            }
            List<RegionEntry> sortedRegionEntries = new ArrayList<>(regionEntriesFor(currentShardAllocations));
            sortedRegionEntries.sort(SHARD_SUITABILITY_ORDERING);
            if (!isAGoodTimeToRebalance(sortedRegionEntries)) {
                return EMPTY_REBALANCE_RESULT;
            }
            RegionEntry mostSuitable = mostSuitableRegion(sortedRegionEntries);
            List<String> leastShards = mostSuitable.shardIds();
            List<String> mostShards = List.of();
            for (RegionEntry entry : sortedRegionEntries) {
                List<String> filtered = entry.shardIds().stream()
                        .filter(id -> !rebalanceInProgress.contains(id))
                        .toList();
                if (filtered.size() > mostShards.size()) {
                    mostShards = filtered;
                }
            }
            int difference = mostShards.size() - leastShards.size();
            if (difference > rebalanceThreshold) {
                int n = Math.min(
                        Math.min(difference - rebalanceThreshold, rebalanceThreshold),
                        maxSimultaneousRebalance - rebalanceInProgress.size());
                if (n <= 0) {
                    return EMPTY_REBALANCE_RESULT;
                }
                List<String> sortedShards = new ArrayList<>(mostShards);
                sortedShards.sort(Comparator.naturalOrder());
                return CompletableFuture.completedFuture(Set.copyOf(sortedShards.subList(0, Math.min(n, sortedShards.size()))));
            }
            return EMPTY_REBALANCE_RESULT;
        }
    }

    /**
     * INTERNAL API：协调器与 {@link ShardRegion} 之间的内部协议消息与领域事件。
     */
    @InternalApi
    public static final class Internal {
        private Internal() {
        }

        /** 由 {@link ClusterSharding} 发送的协调器专用优雅停止消息。 */
        public enum Terminate implements DeadLetterSuppression {
            INSTANCE
        }

        public interface CoordinatorCommand extends ClusterShardingSerializable {
        }

        public interface CoordinatorMessage extends ClusterShardingSerializable {
        }

        public record Register(ActorRef shardRegion) implements CoordinatorCommand, DeadLetterSuppression {
        }

        public record RegisterProxy(ActorRef shardRegionProxy) implements CoordinatorCommand, DeadLetterSuppression {
        }

        public record RegisterAck(ActorRef coordinator) implements CoordinatorMessage {
        }

        public record GetShardHome(String shard) implements CoordinatorCommand, DeadLetterSuppression {
        }

        public record ShardHome(String shard, ActorRef ref) implements CoordinatorMessage {
        }

        public record ShardHomes(Map<ActorRef, List<String>> homes)
                implements CoordinatorMessage, DeadLetterSuppression {
        }

        public record HostShard(String shard) implements CoordinatorMessage {
        }

        public record ShardStarted(String shard) implements CoordinatorMessage {
        }

        public record BeginHandOff(String shard) implements CoordinatorMessage {
        }

        public record BeginHandOffAck(String shard) implements CoordinatorCommand {
        }

        public record HandOff(String shard) implements CoordinatorMessage {
        }

        public record ShardStopped(String shard) implements CoordinatorCommand {
        }

        /** 通知协调器整个 {@link ShardRegion} 已停止。 */
        public record RegionStopped(ActorRef shardRegion) implements CoordinatorCommand {
        }

        /** 显式停止指定集合的分片。 */
        public record StopShards(Set<String> shards) implements CoordinatorCommand {
        }

        /** {@link ShardRegion} 请求全量分片交接以完成优雅下线。 */
        public record GracefulShutdownReq(ActorRef shardRegion)
                implements CoordinatorCommand, DeadLetterSuppression {
        }

        /** 协调器状态变更领域事件。 */
        public sealed interface DomainEvent extends ClusterShardingSerializable
                permits ShardRegionRegistered, ShardRegionProxyRegistered, ShardRegionTerminated,
                ShardRegionProxyTerminated, ShardHomeAllocated, ShardHomeDeallocated,
                ShardCoordinatorInitialized {
        }

        public record ShardRegionRegistered(ActorRef region) implements DomainEvent {
        }

        public record ShardRegionProxyRegistered(ActorRef regionProxy) implements DomainEvent {
        }

        public record ShardRegionTerminated(ActorRef region) implements CoordinatorCommand, DomainEvent {
        }

        public record ShardRegionProxyTerminated(ActorRef regionProxy) implements DomainEvent {
        }

        public record ShardHomeAllocated(String shard, ActorRef region) implements DomainEvent {
        }

        public record ShardHomeDeallocated(String shard) implements DomainEvent {
        }

        public enum ShardCoordinatorInitialized implements DomainEvent {
            INSTANCE
        }

        public enum StateInitialized {
            INSTANCE
        }
    }

    /**
     * 协调器不可变状态快照。
     */
    public record State(
            Map<String, ActorRef> shards,
            Map<ActorRef, List<String>> regions,
            Set<ActorRef> regionProxies,
            Set<String> unallocatedShards,
            boolean rememberEntities) implements ClusterShardingSerializable {

        public static final State EMPTY = new State(Map.of(), Map.of(), Set.of(), Set.of(), false);

        public State(
                Map<String, ActorRef> shards,
                Map<ActorRef, List<String>> regions,
                Set<ActorRef> regionProxies,
                Set<String> unallocatedShards) {
            this(shards, regions, regionProxies, unallocatedShards, false);
        }

        public State withRememberEntities(boolean enabled) {
            if (enabled) {
                return new State(shards, regions, regionProxies, unallocatedShards, true);
            }
            return new State(shards, regions, regionProxies, Set.of(), false);
        }

        public boolean isEmpty() {
            return shards.isEmpty() && regions.isEmpty() && regionProxies.isEmpty();
        }

        public Set<String> allShards() {
            Set<String> all = new HashSet<>(shards.keySet());
            all.addAll(unallocatedShards);
            return Collections.unmodifiableSet(all);
        }

        public State updated(Internal.DomainEvent event) {
            return switch (event) {
                case Internal.ShardRegionRegistered reg -> {
                    ActorRef region = reg.region();
                    if (regions.containsKey(region)) {
                        throw new IllegalArgumentException("Region " + region + " already registered: " + this);
                    }
                    Map<ActorRef, List<String>> nextRegions = new HashMap<>(regions);
                    nextRegions.put(region, List.of());
                    yield new State(shards, Collections.unmodifiableMap(nextRegions),
                            regionProxies, unallocatedShards, rememberEntities);
                }
                case Internal.ShardRegionProxyRegistered reg -> {
                    ActorRef proxy = reg.regionProxy();
                    if (regionProxies.contains(proxy)) {
                        throw new IllegalArgumentException("Region proxy " + proxy + " already registered: " + this);
                    }
                    Set<ActorRef> nextProxies = new HashSet<>(regionProxies);
                    nextProxies.add(proxy);
                    yield new State(shards, regions,
                            Collections.unmodifiableSet(nextProxies), unallocatedShards, rememberEntities);
                }
                case Internal.ShardRegionTerminated term -> {
                    ActorRef region = term.region();
                    if (!regions.containsKey(region)) {
                        throw new IllegalArgumentException("Terminated region " + region + " not registered: " + this);
                    }
                    List<String> lost = regions.get(region);
                    Map<ActorRef, List<String>> nextRegions = new HashMap<>(regions);
                    nextRegions.remove(region);
                    Map<String, ActorRef> nextShards = new HashMap<>(shards);
                    Set<String> nextUnallocated = new HashSet<>(unallocatedShards);
                    for (String s : lost) {
                        nextShards.remove(s);
                        if (rememberEntities) {
                            nextUnallocated.add(s);
                        }
                    }
                    yield new State(
                            Collections.unmodifiableMap(nextShards),
                            Collections.unmodifiableMap(nextRegions),
                            regionProxies,
                            Collections.unmodifiableSet(nextUnallocated),
                            rememberEntities);
                }
                case Internal.ShardRegionProxyTerminated term -> {
                    ActorRef proxy = term.regionProxy();
                    if (!regionProxies.contains(proxy)) {
                        throw new IllegalArgumentException(
                                "Terminated region proxy " + proxy + " not registered: " + this);
                    }
                    Set<ActorRef> nextProxies = new HashSet<>(regionProxies);
                    nextProxies.remove(proxy);
                    yield new State(shards, regions,
                            Collections.unmodifiableSet(nextProxies), unallocatedShards, rememberEntities);
                }
                case Internal.ShardHomeAllocated alloc -> {
                    String shard = alloc.shard();
                    ActorRef region = alloc.region();
                    if (!regions.containsKey(region)) {
                        throw new IllegalArgumentException("Region " + region + " not registered: " + this);
                    }
                    if (shards.containsKey(shard)) {
                        throw new IllegalArgumentException("Shard [" + shard + "] already allocated: " + this);
                    }
                    Map<String, ActorRef> nextShards = new HashMap<>(shards);
                    nextShards.put(shard, region);
                    Map<ActorRef, List<String>> nextRegions = new HashMap<>(regions);
                    List<String> updated = new ArrayList<>(nextRegions.get(region));
                    updated.add(shard);
                    nextRegions.put(region, Collections.unmodifiableList(updated));
                    Set<String> nextUnallocated = new HashSet<>(unallocatedShards);
                    if (rememberEntities) {
                        nextUnallocated.remove(shard);
                    }
                    yield new State(
                            Collections.unmodifiableMap(nextShards),
                            Collections.unmodifiableMap(nextRegions),
                            regionProxies,
                            Collections.unmodifiableSet(nextUnallocated),
                            rememberEntities);
                }
                case Internal.ShardHomeDeallocated dealloc -> {
                    String shard = dealloc.shard();
                    if (!shards.containsKey(shard)) {
                        throw new IllegalArgumentException("Shard [" + shard + "] not allocated: " + this);
                    }
                    ActorRef region = shards.get(shard);
                    if (!regions.containsKey(region)) {
                        throw new IllegalArgumentException(
                                "Region " + region + " for shard [" + shard + "] not registered: " + this);
                    }
                    Map<String, ActorRef> nextShards = new HashMap<>(shards);
                    nextShards.remove(shard);
                    Map<ActorRef, List<String>> nextRegions = new HashMap<>(regions);
                    List<String> updated = new ArrayList<>(nextRegions.get(region));
                    updated.remove(shard);
                    nextRegions.put(region, Collections.unmodifiableList(updated));
                    Set<String> nextUnallocated = new HashSet<>(unallocatedShards);
                    if (rememberEntities) {
                        nextUnallocated.add(shard);
                    }
                    yield new State(
                            Collections.unmodifiableMap(nextShards),
                            Collections.unmodifiableMap(nextRegions),
                            regionProxies,
                            Collections.unmodifiableSet(nextUnallocated),
                            rememberEntities);
                }
                case Internal.ShardCoordinatorInitialized ignored -> this;
            };
        }

        public State withUnallocatedShards(Set<String> nextUnallocated) {
            return new State(shards, regions, regionProxies,
                    Collections.unmodifiableSet(new HashSet<>(nextUnallocated)), rememberEntities);
        }

        public State withRegionRegistered(ActorRef region) {
            return regions.containsKey(region) ? this : updated(new Internal.ShardRegionRegistered(region));
        }

        public State withProxyRegistered(ActorRef proxy) {
            return regionProxies.contains(proxy) ? this : updated(new Internal.ShardRegionProxyRegistered(proxy));
        }

        public State withShardHomeAllocated(String shardId, ActorRef region) {
            return updated(new Internal.ShardHomeAllocated(shardId, region));
        }

        public State withShardHomeDeallocated(String shardId) {
            return updated(new Internal.ShardHomeDeallocated(shardId));
        }

        public State withShardHomeDeallocated(String shardId, boolean rememberEntitiesFlag) {
            State base = rememberEntities == rememberEntitiesFlag ? this : withRememberEntities(rememberEntitiesFlag);
            return base.updated(new Internal.ShardHomeDeallocated(shardId));
        }

        public State withRegionTerminated(ActorRef region, boolean rememberEntitiesFlag) {
            State base = rememberEntities == rememberEntitiesFlag ? this : withRememberEntities(rememberEntitiesFlag);
            return base.updated(new Internal.ShardRegionTerminated(region));
        }

        public State withRegionTerminated(ActorRef region) {
            return withRegionTerminated(region, true);
        }

        @Override
        public String toString() {
            return "State(" + shards + ")";
        }
    }

    private enum RebalanceTick implements DeadLetterSuppression {
        INSTANCE
    }

    private record RebalanceDone(String shard, boolean ok) {
    }

    private record ResendShardHost(String shard, ActorRef region) {
    }

    private record DelayedShardRegionTerminated(ActorRef region) {
    }

    private record StopShardTimeout(UUID requestId) {
    }

    private record WaitingStop(ActorRef replyTo, UUID requestId) {
    }

    private record AllocateShardResult(String shardId, Optional<ActorRef> region, ActorRef getShardHomeSender) {
    }

    private record RebalanceResult(Set<String> shards) {
    }

    /**
     * INTERNAL API：执行单个分片再平衡或下线交接流程的子 Actor。
     */
    @InternalApi
    static final class RebalanceWorker extends AbstractLoggingActorWithTimers {

        record ShardRegionTerminated(ActorRef region) {
        }

        private enum HandOffTimeout {
            INSTANCE
        }

        private final String typeName;
        private final String shard;
        private final ActorRef shardRegionFrom;
        private final boolean isRebalance;
        private final Set<ActorRef> remaining;
        private boolean ownerTerminated = false;

        RebalanceWorker(
                String typeName,
                String shard,
                ActorRef shardRegionFrom,
                Duration handOffTimeout,
                Set<ActorRef> regions,
                boolean isRebalance) {
            this.typeName = typeName;
            this.shard = shard;
            this.shardRegionFrom = shardRegionFrom;
            this.isRebalance = isRebalance;
            this.remaining = new HashSet<>(regions);

            Internal.BeginHandOff begin = new Internal.BeginHandOff(shard);
            for (ActorRef region : regions) {
                region.tell(begin, getSelf());
            }
            if (isRebalance) {
                log().debug("{}: Rebalance [{}] from [{}] regions", typeName, shard, regions.size());
            } else {
                log().debug(
                        "{}: Shutting down shard [{}] from region [{}]. Asking [{}] region(s) to hand-off shard",
                        typeName, shard, shardRegionFrom, regions.size());
            }
            getTimers().startSingleTimer("hand-off-timeout", HandOffTimeout.INSTANCE, handOffTimeout);
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(Internal.BeginHandOffAck.class, ack -> shard.equals(ack.shard()), ack -> {
                        log().debug("{}: BeginHandOffAck for shard [{}] received from [{}].",
                                typeName, shard, getSender());
                        acked(getSender());
                    })
                    .match(ShardRegionTerminated.class, srt -> {
                        ActorRef region = srt.region();
                        if (region.equals(shardRegionFrom)) {
                            ownerTerminated = true;
                        }
                        if (remaining.contains(region)) {
                            log().debug(
                                    "{}: ShardRegion [{}] terminated while waiting for BeginHandOffAck for shard [{}].",
                                    typeName, region, shard);
                            acked(region);
                        }
                    })
                    .match(HandOffTimeout.class, ignored -> {
                        if (isRebalance) {
                            log().debug("{}: Rebalance of [{}] from [{}] timed out",
                                    typeName, shard, shardRegionFrom);
                        } else {
                            log().debug("{}: Shutting down [{}] shard from [{}] timed out",
                                    typeName, shard, shardRegionFrom);
                        }
                        done(false);
                    })
                    .build();
        }

        private void acked(ActorRef shardRegion) {
            remaining.remove(shardRegion);
            if (remaining.isEmpty()) {
                if (ownerTerminated) {
                    log().debug(
                            "{}: All shard regions acked and owner [{}] of shard [{}] already terminated, completing handoff.",
                            typeName, shardRegionFrom, shard);
                    done(true);
                } else {
                    log().debug("{}: All shard regions acked, handing off shard [{}].", typeName, shard);
                    shardRegionFrom.tell(new Internal.HandOff(shard), getSelf());
                    getContext().become(stoppingShard(), true);
                }
            } else {
                log().debug("{}: Remaining shard regions for shard [{}]: {}", typeName, shard, remaining.size());
            }
        }

        private Receive stoppingShard() {
            return receiveBuilder()
                    .match(Internal.ShardStopped.class, s -> shard.equals(s.shard()), ignored -> done(true))
                    .match(HandOffTimeout.class, ignored -> done(false))
                    .match(ShardRegionTerminated.class, srt -> shardRegionFrom.equals(srt.region()), ignored -> {
                        log().debug(
                                "{}: ShardRegion [{}] terminated while waiting for ShardStopped for shard [{}].",
                                typeName, shardRegionFrom, shard);
                        done(true);
                    })
                    .build();
        }

        private void done(boolean ok) {
            getContext().getParent().tell(new RebalanceDone(shard, ok), getSelf());
            getContext().stop(getSelf());
        }
    }

    static Props rebalanceWorkerProps(
            String typeName,
            String shard,
            ActorRef shardRegionFrom,
            Duration handOffTimeout,
            Set<ActorRef> regions,
            boolean isRebalance) {
        return Props.create(RebalanceWorker.class,
                () -> new RebalanceWorker(typeName, shard, shardRegionFrom, handOffTimeout, regions, isRebalance));
    }

    /**
     * INTERNAL STABLE API：创建基于 DData 的 {@link DDataShardCoordinator} {@link Props}。
     */
    @InternalStableApi
    public static Props props(
            String typeName,
            ClusterShardingSettings settings,
            ShardAllocationStrategy allocationStrategy,
            ActorRef replicator,
            int majorityMinCap,
            RememberEntitiesStore.Provider rememberEntitiesProvider) {
        return Props.create(DDataShardCoordinator.class, () -> new DDataShardCoordinator(
                typeName,
                settings,
                allocationStrategy,
                replicator,
                majorityMinCap,
                rememberEntitiesProvider)).withDeploy(Deploy.local);
    }

    protected final String typeName;
    protected final ClusterShardingSettings settings;
    protected final ShardAllocationStrategy allocationStrategy;
    protected final Cluster cluster;
    private final boolean verboseDebug;
    private final ActorRef ignoreRef;
    private final Duration removalMargin;
    private final int minMembers;

    protected State state;
    private boolean allRegionsRegistered = false;
    private boolean preparingForShutdown = false;
    private Map<String, Set<ActorRef>> rebalanceInProgress = new HashMap<>();
    private final Set<ActorRef> rebalanceWorkers = new HashSet<>();
    private final Map<String, Cancellable> unAckedHostShards = new HashMap<>();
    private final Map<String, Set<WaitingStop>> waitingForShardsToStop = new HashMap<>();
    private final Set<ActorRef> gracefulShutdownInProgress = new HashSet<>();
    private boolean waitingForLocalRegionToTerminate = false;
    private final Set<ActorRef> aliveRegions = new HashSet<>();
    private final Set<ActorRef> regionTerminationInProgress = new HashSet<>();

    protected ShardCoordinator(
            String typeName,
            ClusterShardingSettings settings,
            ShardAllocationStrategy allocationStrategy) {
        this.typeName = typeName;
        this.settings = settings;
        this.allocationStrategy = allocationStrategy;
        this.cluster = Cluster.get(getContext().getSystem());
        this.verboseDebug = getContext().getSystem().settings().config()
                .getBoolean("tapio.cluster.sharding.verbose-debug-logging");
        this.ignoreRef = ((ExtendedActorSystem) getContext().getSystem()).provider().ignoreRef();
        this.removalMargin = cluster.downingProvider().downRemovalMargin();
        this.minMembers = settings.role()
                .map(r -> cluster.settings().MinNrOfMembersOfRole.getOrDefault(r, 1))
                .orElse(cluster.settings().MinNrOfMembers);
        this.state = State.EMPTY.withRememberEntities(settings.rememberEntities());
        cluster.subscribe(
                getSelf(),
                ClusterEvent.SubscriptionInitialStateMode.InitialStateAsEvents,
                ClusterEvent.ClusterShuttingDown.class,
                ClusterEvent.MemberReadyForShutdown.class,
                ClusterEvent.MemberPreparingForShutdown.class);
    }

    @Override
    public void preStart() {
        Duration rebalanceInterval = settings.tuningParameters().rebalanceInterval();
        getTimers().startTimerWithFixedDelay(RebalanceTick.INSTANCE, RebalanceTick.INSTANCE, rebalanceInterval);
        allocationStrategy.start(getContext().getSystem());
    }

    @Override
    public void postStop() throws Exception {
        try {
            super.postStop();
        } finally {
            for (Cancellable c : unAckedHostShards.values()) {
                c.cancel();
            }
            unAckedHostShards.clear();
            cluster.unsubscribe(getSelf());
        }
    }

    protected boolean isMember(ActorRef region) {
        Address regionAddress = region.path().address();
        if (regionAddress.equals(getSelf().path().address())) {
            return true;
        }
        for (Member m : cluster.state().members()) {
            if (m.address().equals(regionAddress) && m.status() == MemberStatus.Up) {
                return true;
            }
        }
        return false;
    }

    protected Receive active() {
        return receiveBuilder()
                .match(Internal.Register.class, reg -> {
                    ActorRef region = reg.shardRegion();
                    if (isMember(region)) {
                        log().debug("{}: ShardRegion registered: [{}]", typeName, region);
                        aliveRegions.add(region);
                        if (state.regions().containsKey(region)) {
                            region.tell(new Internal.RegisterAck(getSelf()), getSelf());
                            informAboutCurrentShards(region);
                            allocateShardHomesForRememberEntities();
                        } else {
                            gracefulShutdownInProgress.remove(region);
                            informAboutCurrentShards(region);
                            update(new Internal.ShardRegionRegistered(region), evt -> {
                                state = state.updated(evt);
                                getContext().watch(region);
                                region.tell(new Internal.RegisterAck(getSelf()), getSelf());
                                allocateShardHomesForRememberEntities();
                            });
                        }
                    } else {
                        log().debug(
                                "{}: ShardRegion [{}] was not registered since the coordinator currently does not know about a node of that region",
                                typeName, region);
                    }
                })
                .match(Internal.RegisterProxy.class, reg -> {
                    ActorRef proxy = reg.shardRegionProxy();
                    if (isMember(proxy)) {
                        log().debug("{}: ShardRegion proxy registered: [{}]", typeName, proxy);
                        informAboutCurrentShards(proxy);
                        if (state.regionProxies().contains(proxy)) {
                            proxy.tell(new Internal.RegisterAck(getSelf()), getSelf());
                        } else {
                            update(new Internal.ShardRegionProxyRegistered(proxy), evt -> {
                                state = state.updated(evt);
                                getContext().watch(proxy);
                                proxy.tell(new Internal.RegisterAck(getSelf()), getSelf());
                            });
                        }
                    }
                })
                .match(Internal.GetShardHome.class, gsh -> {
                    String shard = gsh.shard();
                    if (!handleGetShardHome(shard)) {
                        Map<ActorRef, List<String>> activeRegions = new HashMap<>(state.regions());
                        activeRegions.keySet().removeAll(gracefulShutdownInProgress);
                        activeRegions.keySet().removeAll(regionTerminationInProgress);
                        if (!activeRegions.isEmpty()) {
                            ActorRef replyTo = getSender();
                            ActorRef self = getSelf();
                            CompletionStage<ActorRef> regionFuture =
                                    allocationStrategy.allocateShard(replyTo, shard, activeRegions);
                            CompletableFuture<ActorRef> cf = regionFuture.toCompletableFuture();
                            if (cf.isDone() && !cf.isCompletedExceptionally()) {
                                continueGetShardHome(shard, cf.getNow(null), replyTo);
                            } else {
                                cf.whenComplete((region, err) -> {
                                    if (err != null) {
                                        log().error(err, "{}: Shard [{}] allocation failed.", typeName, shard);
                                        self.tell(new AllocateShardResult(shard, Optional.empty(), replyTo),
                                                ActorRef.noSender);
                                    } else {
                                        self.tell(new AllocateShardResult(shard, Optional.ofNullable(region), replyTo),
                                                ActorRef.noSender);
                                    }
                                });
                            }
                        }
                    }
                })
                .match(AllocateShardResult.class, ar -> {
                    if (ar.region().isEmpty()) {
                        log().debug("{}: Shard [{}] allocation failed. It will be retried.", typeName, ar.shardId());
                    } else {
                        continueGetShardHome(ar.shardId(), ar.region().get(), ar.getShardHomeSender());
                    }
                })
                .match(Internal.ShardStarted.class, ss -> {
                    ActorRef owner = state.shards().get(ss.shard());
                    if (owner != null && owner.equals(getSender())) {
                        cancelUnAckedHostShard(ss.shard());
                    }
                })
                .match(ResendShardHost.class, rsh -> {
                    if (!rebalanceInProgress.containsKey(rsh.shard())
                            && !gracefulShutdownInProgress.contains(rsh.region())
                            && !regionTerminationInProgress.contains(rsh.region())
                            && rsh.region().equals(state.shards().get(rsh.shard()))) {
                        sendHostShardMsg(rsh.shard(), rsh.region());
                    }
                })
                .match(RebalanceTick.class, ignored -> {
                    if (!state.regions().isEmpty() && !preparingForShutdown) {
                        ActorRef self = getSelf();
                        CompletionStage<Set<String>> shardsFuture =
                                allocationStrategy.rebalance(state.regions(), Set.copyOf(rebalanceInProgress.keySet()));
                        CompletableFuture<Set<String>> cf = shardsFuture.toCompletableFuture();
                        if (cf.isDone() && !cf.isCompletedExceptionally()) {
                            continueRebalance(cf.getNow(Set.of()));
                        } else {
                            cf.whenComplete((shards, err) -> self.tell(
                                    new RebalanceResult(err != null || shards == null ? Set.of() : shards),
                                    ActorRef.noSender));
                        }
                    }
                })
                .match(RebalanceResult.class, rr -> continueRebalance(rr.shards()))
                .match(RebalanceDone.class, this::onRebalanceDone)
                .match(Internal.GracefulShutdownReq.class, req -> onGracefulShutdownReq(req.shardRegion()))
                .match(ShardRegion.GetClusterShardingStats.class, this::handleGetClusterShardingStats)
                .match(ClusterEvent.ClusterShuttingDown.class, ignored -> {
                    log().debug("{}: Shutting down ShardCoordinator", typeName);
                    getContext().become(shuttingDown());
                })
                .match(ClusterEvent.MemberPreparingForShutdown.class, ignored -> markPreparingForShutdown())
                .match(ClusterEvent.MemberReadyForShutdown.class, ignored -> markPreparingForShutdown())
                .match(ShardRegion.GetCurrentRegions.class, ignored -> {
                    Set<Address> addrs = new HashSet<>();
                    for (ActorRef ref : state.regions().keySet()) {
                        Address addr = ref.path().address();
                        addrs.add(addr.host() == null ? cluster.selfAddress() : addr);
                    }
                    getSender().tell(new ShardRegion.CurrentRegions(Set.copyOf(addrs)), getSelf());
                })
                .match(Internal.Terminate.class, ignored -> terminate())
                .build()
                .orElse(receiveTerminated());
    }

    private void markPreparingForShutdown() {
        if (!preparingForShutdown) {
            log().info(
                    "{}: Shard coordinator detected prepare for full cluster shutdown. No new rebalances will take place.",
                    typeName);
            getTimers().cancel(RebalanceTick.INSTANCE);
            preparingForShutdown = true;
        }
    }

    private void onRebalanceDone(RebalanceDone rd) {
        rebalanceWorkers.remove(getSender());
        String shard = rd.shard();
        if (rd.ok()) {
            log().debug("{}: Shard [{}] deallocation completed successfully.", typeName, shard);
            Set<WaitingStop> waiting = waitingForShardsToStop.remove(shard);
            if (waiting != null) {
                for (WaitingStop ws : waiting) {
                    ws.replyTo().tell(new Internal.ShardStopped(shard), getSelf());
                }
            }
            cancelUnAckedHostShard(shard);
            if (state.shards().containsKey(shard)) {
                update(new Internal.ShardHomeDeallocated(shard), evt -> {
                    log().debug("{}: Shard [{}] deallocated after", typeName, shard);
                    state = state.updated(evt);
                    clearRebalanceInProgress(shard);
                    allocateShardHomesForRememberEntities();
                    getSelf().tell(new Internal.GetShardHome(shard), ignoreRef);
                });
            } else {
                clearRebalanceInProgress(shard);
            }
        } else {
            log().warning(
                    "{}: Shard [{}] deallocation didn't complete within [{}].",
                    typeName, shard, settings.tuningParameters().handOffTimeout());
            clearRebalanceInProgress(shard);
            ActorRef owner = state.shards().get(shard);
            if (owner != null
                    && !gracefulShutdownInProgress.contains(owner)
                    && !regionTerminationInProgress.contains(owner)) {
                sendHostShardMsg(shard, owner);
            }
        }
    }

    private void onGracefulShutdownReq(ActorRef region) {
        List<String> shards = state.regions().get(region);
        if (shards == null) {
            log().debug("{}: Unknown region requested graceful shutdown [{}]", typeName, region);
            return;
        }
        if (!gracefulShutdownInProgress.contains(region)) {
            if (log().isDebugEnabled()) {
                if (verboseDebug) {
                    log().debug("{}: Graceful shutdown of {} region [{}] with [{}] shards [{}] started",
                            typeName,
                            region.path().address().hasLocalScope() ? "local" : "",
                            region,
                            shards.size(),
                            String.join(", ", shards));
                } else {
                    log().debug("{}: Graceful shutdown of region [{}] with [{}] shards",
                            typeName, region, shards.size());
                }
            }
            gracefulShutdownInProgress.add(region);
            shutdownShards(region, Set.copyOf(shards));
        } else {
            Set<String> shardsToShutdown = new HashSet<>();
            for (String s : shards) {
                if (!rebalanceInProgress.containsKey(s)) {
                    shardsToShutdown.add(s);
                }
            }
            if (!shardsToShutdown.isEmpty()) {
                log().debug(
                        "{}: Retrying graceful shutdown of region [{}] for [{}] remaining shards",
                        typeName, region, shardsToShutdown.size());
                shutdownShards(region, shardsToShutdown);
            }
        }
    }

    private void handleGetClusterShardingStats(ShardRegion.GetClusterShardingStats req) {
        ActorRef replyTo = getSender();
        if (aliveRegions.isEmpty()) {
            replyTo.tell(new ShardRegion.ClusterShardingStats(Map.of()), getSelf());
            return;
        }
        Address selfAddr = cluster.selfAddress();
        List<CompletableFuture<Map.Entry<Address, ShardRegion.ShardRegionStats>>> futures = new ArrayList<>();
        for (ActorRef regionActor : List.copyOf(aliveRegions)) {
            CompletableFuture<Map.Entry<Address, ShardRegion.ShardRegionStats>> f = Patterns
                    .ask(regionActor, ShardRegion.GetShardRegionStats.INSTANCE, req.timeout())
                    .toCompletableFuture()
                    .thenApply(resp -> {
                        Address regionAddress = regionActor.path().address();
                        Address address = (regionAddress.hasLocalScope()
                                && regionAddress.system().equals(selfAddr.system()))
                                ? selfAddr
                                : regionAddress;
                        return Map.entry(address, (ShardRegion.ShardRegionStats) resp);
                    });
            futures.add(f);
        }
        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> {
                    Map<Address, ShardRegion.ShardRegionStats> result = new HashMap<>();
                    for (var f : futures) {
                        var entry = f.join();
                        result.put(entry.getKey(), entry.getValue());
                    }
                    return new ShardRegion.ClusterShardingStats(Map.copyOf(result));
                })
                .exceptionally(err -> {
                    Throwable cause = err instanceof CompletionException ce ? ce.getCause() : err;
                    if (cause instanceof AskTimeoutException) {
                        return new ShardRegion.ClusterShardingStats(Map.of());
                    }
                    if (err instanceof RuntimeException re) {
                        throw re;
                    }
                    throw new CompletionException(cause);
                })
                .thenAccept(stats -> replyTo.tell(stats, getSelf()));
    }

    private void terminate() {
        boolean hasLocalAlive = aliveRegions.stream().anyMatch(r -> r.path().address().hasLocalScope());
        boolean hasLocalShutting = gracefulShutdownInProgress.stream().anyMatch(r -> r.path().address().hasLocalScope());
        if (hasLocalAlive || hasLocalShutting) {
            aliveRegions.stream()
                    .filter(r -> r.path().address().hasLocalScope())
                    .findFirst()
                    .ifPresent(region -> region.tell(ShardRegion.GracefulShutdown.INSTANCE, getSelf()));
            log().debug("{}: Deferring coordinator termination until local region has terminated", typeName);
            waitingForLocalRegionToTerminate = true;
        } else {
            if (rebalanceInProgress.isEmpty()) {
                log().debug("{}: Received termination message.", typeName);
            } else if (log().isDebugEnabled()) {
                if (verboseDebug) {
                    log().debug(
                            "{}: Received termination message. Rebalance in progress of [{}] shards [{}].",
                            typeName, rebalanceInProgress.size(), String.join(", ", rebalanceInProgress.keySet()));
                } else {
                    log().debug(
                            "{}: Received termination message. Rebalance in progress of [{}] shards.",
                            typeName, rebalanceInProgress.size());
                }
            }
            getContext().stop(getSelf());
        }
    }

    private void clearRebalanceInProgress(String shard) {
        Set<ActorRef> pending = rebalanceInProgress.remove(shard);
        if (pending != null) {
            Internal.GetShardHome msg = new Internal.GetShardHome(shard);
            for (ActorRef s : pending) {
                getSelf().tell(msg, s);
            }
        }
    }

    private void deferGetShardHomeRequest(String shard, ActorRef from) {
        log().debug(
                "{}: GetShardHome [{}] request from [{}] deferred, because rebalance is in progress for this shard. It will be handled when rebalance is done.",
                typeName, shard, from);
        Set<ActorRef> current = rebalanceInProgress.computeIfAbsent(shard, k -> new HashSet<>());
        current.add(from);
    }

    private void informAboutCurrentShards(ActorRef ref) {
        int batchSize = 500;
        if (state.shards().isEmpty()) {
            return;
        }
        log().debug("{}: Informing [{}] about (up to) [{}] shards in batches of [{}]",
                typeName, ref, state.shards().size(), batchSize);
        List<Map.Entry<ActorRef, String>> items = new ArrayList<>();
        for (Map.Entry<ActorRef, List<String>> entry : state.regions().entrySet()) {
            for (String shard : entry.getValue()) {
                if (!rebalanceInProgress.containsKey(shard)) {
                    items.add(Map.entry(entry.getKey(), shard));
                }
            }
        }
        int batches = 0;
        for (int i = 0; i < items.size() && batches < 10; i += batchSize) {
            int end = Math.min(i + batchSize, items.size());
            Map<ActorRef, List<String>> subMap = new HashMap<>();
            for (int j = i; j < end; j++) {
                var e = items.get(j);
                subMap.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).add(e.getValue());
            }
            ref.tell(new Internal.ShardHomes(subMap), getSelf());
            batches++;
        }
    }

    protected boolean handleGetShardHome(String shard) {
        if (rebalanceInProgress.containsKey(shard)) {
            deferGetShardHomeRequest(shard, getSender());
            unstashOneGetShardHomeRequest();
            return true;
        }
        if (!hasAllRegionsRegistered()) {
            log().debug(
                    "{}: GetShardHome [{}] request from [{}] ignored, because not all regions have registered yet.",
                    typeName, shard, getSender());
            return true;
        }
        ActorRef owner = state.shards().get(shard);
        if (owner != null) {
            if (regionTerminationInProgress.contains(owner)) {
                log().debug(
                        "{}: GetShardHome [{}] request ignored, due to region [{}] termination in progress.",
                        typeName, shard, owner);
            } else {
                getSender().tell(new Internal.ShardHome(shard, owner), getSelf());
            }
            unstashOneGetShardHomeRequest();
            return true;
        }
        return false;
    }

    protected Receive receiveTerminated() {
        return receiveBuilder()
                .match(Terminated.class, t -> {
                    ActorRef ref = t.actor();
                    if (state.regions().containsKey(ref)) {
                        if (!removalMargin.isZero() && t.addressTerminated() && aliveRegions.contains(ref)) {
                            getContext().getSystem().scheduler().scheduleOnce(
                                    removalMargin,
                                    getSelf(),
                                    new DelayedShardRegionTerminated(ref),
                                    getContext().getDispatcher(),
                                    getSelf());
                            regionTerminationInProgress.add(ref);
                        } else {
                            regionTerminated(ref);
                        }
                    } else if (state.regionProxies().contains(ref)) {
                        regionProxyTerminated(ref);
                    }
                })
                .match(Internal.RegionStopped.class, rs -> {
                    log().debug("{}: ShardRegion stopped: [{}]", typeName, rs.shardRegion());
                    regionTerminated(rs.shardRegion());
                })
                .match(DelayedShardRegionTerminated.class, d -> regionTerminated(d.region()))
                .match(Internal.StopShards.class, this::onStopShards)
                .match(StopShardTimeout.class, this::onStopShardTimeout)
                .build();
    }

    private void onStopShards(Internal.StopShards cmd) {
        Set<String> shardIds = cmd.shards();
        if (settings.rememberEntities()) {
            log().error(
                    "{}: Stop shards cannot be combined with remember entities, ignoring command to stop [{}]",
                    typeName, String.join(", ", shardIds));
        } else if (!state.regions().isEmpty() && !preparingForShutdown) {
            UUID requestId = UUID.randomUUID();
            Set<String> runningShards = new HashSet<>();
            for (String shardId : shardIds) {
                if (state.shards().containsKey(shardId)) {
                    runningShards.add(shardId);
                } else {
                    getSender().tell(new Internal.ShardStopped(shardId), getSelf());
                }
            }
            if (!runningShards.isEmpty()) {
                for (String shard : runningShards) {
                    waitingForShardsToStop.computeIfAbsent(shard, k -> new HashSet<>())
                            .add(new WaitingStop(getSender(), requestId));
                }
                Map<ActorRef, Set<String>> shardsPerRegion = new HashMap<>();
                List<String> shardsToStop = new ArrayList<>();
                for (String shard : runningShards) {
                    if (!rebalanceInProgress.containsKey(shard)) {
                        shardsToStop.add(shard);
                        ActorRef owner = state.shards().get(shard);
                        if (owner != null) {
                            shardsPerRegion.computeIfAbsent(owner, k -> new HashSet<>()).add(shard);
                        }
                    }
                }
                log().info("{}: Explicitly stopping shards [{}] (request id [{}])",
                        typeName, String.join(", ", shardsToStop), requestId);
                for (Map.Entry<ActorRef, Set<String>> entry : shardsPerRegion.entrySet()) {
                    shutdownShards(entry.getKey(), entry.getValue());
                }
                StopShardTimeout timeout = new StopShardTimeout(requestId);
                getTimers().startSingleTimer(timeout, timeout, settings.tuningParameters().handOffTimeout());
            }
        } else {
            log().warning(
                    "{}: Explicit stop shards of shards [{}] ignored (no known regions or sharding shutting down)",
                    typeName, String.join(", ", shardIds));
        }
    }

    private void onStopShardTimeout(StopShardTimeout timeout) {
        UUID requestId = timeout.requestId();
        List<String> timedOutShards = new ArrayList<>();
        Iterator<Map.Entry<String, Set<WaitingStop>>> it = waitingForShardsToStop.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, Set<WaitingStop>> entry = it.next();
            boolean matched = entry.getValue().removeIf(ws -> ws.requestId().equals(requestId));
            if (matched) {
                timedOutShards.add(entry.getKey());
            }
            if (entry.getValue().isEmpty()) {
                it.remove();
            }
        }
        if (!timedOutShards.isEmpty()) {
            log().info("{}: Stop shard request [{}] timed out for shards [{}]",
                    typeName, requestId, String.join(", ", timedOutShards));
        }
    }

    protected abstract <E extends Internal.DomainEvent> void update(E evt, Consumer<E> callback);

    protected void watchStateActors() {
        Set<Address> nodes = new HashSet<>();
        for (Member m : cluster.state().members()) {
            nodes.add(m.address());
        }
        for (ActorRef ref : List.copyOf(state.regions().keySet())) {
            Address a = ref.path().address();
            if (a.hasLocalScope() || nodes.contains(a)) {
                getContext().watch(ref);
            } else {
                regionTerminated(ref);
            }
        }
        for (ActorRef ref : List.copyOf(state.regionProxies())) {
            Address a = ref.path().address();
            if (a.hasLocalScope() || nodes.contains(a)) {
                getContext().watch(ref);
            } else {
                regionProxyTerminated(ref);
            }
        }
        getContext().getSystem().scheduler().scheduleOnce(
                Duration.ofMillis(500),
                getSelf(),
                Internal.StateInitialized.INSTANCE,
                getContext().getDispatcher(),
                getSelf());
    }

    protected void stateInitialized() {
        for (Map.Entry<String, ActorRef> entry : state.shards().entrySet()) {
            sendHostShardMsg(entry.getKey(), entry.getValue());
        }
        allocateShardHomesForRememberEntities();
    }

    protected boolean hasAllRegionsRegistered() {
        if (allRegionsRegistered) {
            return true;
        }
        allRegionsRegistered = aliveRegions.size() >= minMembers;
        return allRegionsRegistered;
    }

    protected void regionTerminated(ActorRef ref) {
        RebalanceWorker.ShardRegionTerminated workerMsg = new RebalanceWorker.ShardRegionTerminated(ref);
        for (ActorRef worker : rebalanceWorkers) {
            worker.tell(workerMsg, getSelf());
        }
        if (state.regions().containsKey(ref)) {
            if (log().isDebugEnabled()) {
                log().debug("{}: ShardRegion terminated{}: [{}]",
                        typeName,
                        gracefulShutdownInProgress.contains(ref) ? " (gracefully)" : "",
                        ref);
            }
            regionTerminationInProgress.add(ref);
            for (String s : state.regions().get(ref)) {
                cancelUnAckedHostShard(s);
                getSelf().tell(new Internal.GetShardHome(s), ignoreRef);
            }
            update(new Internal.ShardRegionTerminated(ref), evt -> {
                state = state.updated(evt);
                gracefulShutdownInProgress.remove(ref);
                regionTerminationInProgress.remove(ref);
                aliveRegions.remove(ref);
                allocateShardHomesForRememberEntities();
                if (ref.path().address().hasLocalScope() && waitingForLocalRegionToTerminate) {
                    log().debug("{}: Local region stopped, terminating coordinator", typeName);
                    terminate();
                }
            });
        }
    }

    protected void regionProxyTerminated(ActorRef ref) {
        RebalanceWorker.ShardRegionTerminated workerMsg = new RebalanceWorker.ShardRegionTerminated(ref);
        for (ActorRef worker : rebalanceWorkers) {
            worker.tell(workerMsg, getSelf());
        }
        if (state.regionProxies().contains(ref)) {
            log().debug("{}: ShardRegion proxy terminated: [{}]", typeName, ref);
            update(new Internal.ShardRegionProxyTerminated(ref), evt -> state = state.updated(evt));
        }
    }

    protected Receive shuttingDown() {
        return receiveBuilder().matchAny(ignored -> {
        }).build();
    }

    private void cancelUnAckedHostShard(String shard) {
        Cancellable cancel = unAckedHostShards.remove(shard);
        if (cancel != null) {
            cancel.cancel();
        }
    }

    protected void sendHostShardMsg(String shard, ActorRef region) {
        cancelUnAckedHostShard(shard);
        region.tell(new Internal.HostShard(shard), getSelf());
        Cancellable cancel = getContext().getSystem().scheduler().scheduleOnce(
                settings.tuningParameters().shardStartTimeout(),
                getSelf(),
                new ResendShardHost(shard, region),
                getContext().getDispatcher(),
                getSelf());
        unAckedHostShards.put(shard, cancel);
    }

    protected void allocateShardHomesForRememberEntities() {
        if (settings.rememberEntities() && !state.unallocatedShards().isEmpty()) {
            for (String shard : state.unallocatedShards()) {
                getSelf().tell(new Internal.GetShardHome(shard), ignoreRef);
            }
        }
    }

    protected void continueGetShardHome(String shard, ActorRef region, ActorRef getShardHomeSender) {
        if (rebalanceInProgress.containsKey(shard)) {
            deferGetShardHomeRequest(shard, getShardHomeSender);
            return;
        }
        ActorRef existing = state.shards().get(shard);
        if (existing != null) {
            getShardHomeSender.tell(new Internal.ShardHome(shard, existing), getSelf());
            return;
        }
        if (region != null
                && state.regions().containsKey(region)
                && !gracefulShutdownInProgress.contains(region)
                && !regionTerminationInProgress.contains(region)) {
            update(new Internal.ShardHomeAllocated(shard, region), evt -> {
                state = state.updated(evt);
                log().debug("{}: Shard [{}] allocated at [{}]", typeName, evt.shard(), evt.region());
                sendHostShardMsg(evt.shard(), evt.region());
                getShardHomeSender.tell(new Internal.ShardHome(evt.shard(), evt.region()), getSelf());
            });
        } else {
            if (verboseDebug) {
                log().debug(
                        "{}: Allocated region [{}] for shard [{}] is not (any longer) one of the registered regions: {}",
                        typeName, region, shard, state);
            } else {
                log().debug(
                        "{}: Allocated region [{}] for shard [{}] is not (any longer) one of the registered regions.",
                        typeName, region, shard);
            }
        }
    }

    protected abstract void unstashOneGetShardHomeRequest();

    private void startShardRebalanceIfNeeded(
            String shard,
            ActorRef from,
            Duration handOffTimeout,
            boolean isRebalance) {
        if (!rebalanceInProgress.containsKey(shard)) {
            cancelUnAckedHostShard(shard);
            rebalanceInProgress.put(shard, new HashSet<>());
            Set<ActorRef> targets = new HashSet<>(state.regions().keySet());
            targets.addAll(state.regionProxies());
            ActorRef worker = getContext().actorOf(
                    rebalanceWorkerProps(typeName, shard, from, handOffTimeout, targets, isRebalance)
                            .withDispatcher(getContext().props().dispatcher()));
            rebalanceWorkers.add(worker);
        } else if (!isRebalance) {
            log().info(
                    "{}: Shutdown handoff for shard [{}] from [{}] deferred because rebalance is already in progress.",
                    typeName, shard, from);
        }
    }

    protected void continueRebalance(Set<String> shards) {
        if (log().isInfoEnabled() && (!shards.isEmpty() || !rebalanceInProgress.isEmpty())) {
            log().info(
                    "{}: Starting rebalance for shards [{}]. Current shards rebalancing: [{}]",
                    typeName, String.join(",", shards), String.join(",", rebalanceInProgress.keySet()));
        }
        for (String shard : shards) {
            if (!rebalanceInProgress.containsKey(shard)) {
                ActorRef from = state.shards().get(shard);
                if (from != null) {
                    log().debug("{}: Rebalance shard [{}] from [{}]", typeName, shard, from);
                    startShardRebalanceIfNeeded(
                            shard, from, settings.tuningParameters().handOffTimeout(), true);
                } else {
                    log().debug("{}: Rebalance of non-existing shard [{}] is ignored", typeName, shard);
                }
            }
        }
    }

    protected void shutdownShards(ActorRef shuttingDownRegion, Set<String> shards) {
        if (log().isInfoEnabled() && !shards.isEmpty()) {
            log().info(
                    "{}: Starting shutting down shards [{}] due to region shutting down or explicit stopping of shards.",
                    typeName, String.join(",", shards));
        }
        for (String shard : shards) {
            startShardRebalanceIfNeeded(
                    shard, shuttingDownRegion, settings.tuningParameters().handOffTimeout(), false);
        }
    }
}
