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

import com.typesafe.config.Config;
import io.github.espen7.tapio.Done;
import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.CoordinatedShutdown;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.RootActorPath;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.event.Logging;
import io.github.espen7.tapio.event.LoggingAdapter;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.remote.QuarantinedEvent;
import io.github.espen7.tapio.remote.RemoteActorRefProvider;
import io.github.espen7.tapio.remote.RemoteSettings;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

/**
 * INTERNAL API：集群核心状态机 Actor（对齐 Pekko {@code ClusterCoreDaemon}），
 * 负责维护 {@link MembershipState}、执行种子节点加入探测、Gossip 摘要与状态同步、
 * 不可达成员收割、Leader 状态迁移以及退出/Down 关闭协同。
 */
@InternalApi
public final class ClusterCoreDaemon extends AbstractLoggingActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    /** Leader 退出完成前发送随机全量 Gossip 的次数。 */
    public static final int NumberOfGossipsBeforeShutdownWhenLeaderExits = 5;
    /** 本节点被 Down 后触发关闭前发送随机全量 Gossip 的次数。 */
    public static final int MaxGossipsBeforeShuttingDownMyself = 5;
    /** 本节点被 Down 后等待确认扩散的最大周期数。 */
    public static final int MaxTicksBeforeShuttingDownMyself = 4;

    private final Cluster cluster;
    private final ActorRef publisher;
    private final JoinConfigCompatChecker joinConfigCompatChecker;
    private final ClusterSettings settings;
    private final UniqueAddress selfUniqueAddress;
    private final Address selfAddress;
    private final String selfDc;
    private final String vclockNode;
    private final LoggingAdapter gossipLogger;
    private final GossipTargetSelector gossipTargetSelector;
    private final boolean statsEnabled;
    private final Set<String> acceptedProtocols;
    private final CompletableFuture<Done> selfExiting = new CompletableFuture<>();
    private final CoordinatedShutdown coordShutdown;
    private final Cancellable gossipTask;
    private final Cancellable failureDetectorReaperTask;
    private final Cancellable leaderActionsTask;
    private final Optional<Cancellable> publishStatsTask;

    private MembershipState membershipState;
    private boolean isCurrentlyLeader = false;
    private GossipStats gossipStats = GossipStats.EMPTY;
    private List<Address> seedNodes;
    private ActorRef seedNodeProcess;
    private int seedNodeProcessCounter = 0;
    private Long joinSeedNodesDeadlineNanos;
    private int leaderActionCounter = 0;
    private int selfDownCounter = 0;
    private boolean preparingForShutdown = false;
    private boolean exitingTasksInProgress = false;
    private boolean exitingTasksCompleted = false;
    private Set<UniqueAddress> exitingConfirmed = new HashSet<>();

    private boolean canStartExiting() {
        return !exitingTasksInProgress && !exitingTasksCompleted;
    }

    /**
     * 创建 {@link ClusterCoreDaemon} 的 {@link Props}。
     *
     * @param cluster 所属 {@link Cluster} 扩展实例
     * @param publisher 领域事件发布 Actor
     * @param joinConfigCompatChecker 加入配置兼容性校验器
     * @return Actor {@link Props}
     */
    public static Props props(
            Cluster cluster, ActorRef publisher, JoinConfigCompatChecker joinConfigCompatChecker) {
        return Props.create(ClusterCoreDaemon.class,
                () -> new ClusterCoreDaemon(cluster, publisher, joinConfigCompatChecker));
    }

    private ClusterCoreDaemon(
            Cluster cluster, ActorRef publisher, JoinConfigCompatChecker joinConfigCompatChecker) {
        this.cluster = cluster;
        this.publisher = publisher;
        this.joinConfigCompatChecker = joinConfigCompatChecker;
        this.settings = cluster.settings();
        this.selfUniqueAddress = cluster.selfUniqueAddress();
        this.selfAddress = cluster.selfAddress();
        this.selfDc = cluster.selfDataCenter();
        this.vclockNode = Gossip.vclockName(selfUniqueAddress);
        this.gossipLogger = Logging.getLogger(getContext().system(), self.path().toString(), ClusterCoreDaemon.class);
        this.gossipTargetSelector = new GossipTargetSelector(
                settings.GossipDifferentViewProbability,
                settings.ReduceGossipDifferentViewProbability,
                settings.CrossDcGossipProbability);
        this.membershipState = new MembershipState(
                Gossip.EMPTY, selfUniqueAddress, settings.SelfDataCenter, settings.CrossDcConnections);
        this.statsEnabled = settings.PublishStatsInterval.isPresent();

        RemoteSettings remoteSettings = new RemoteSettings(getContext().system().settings().config());
        Set<String> protocols = new HashSet<>(remoteSettings.AcceptProtocolNames);
        for (String p : remoteSettings.AcceptProtocolNames) {
            protocols.add(p + ".tcp");
            protocols.add(p + ".ssl.tcp");
        }
        if (selfAddress.protocol() != null && !selfAddress.protocol().isEmpty()) {
            protocols.add(selfAddress.protocol());
        }
        this.acceptedProtocols = Set.copyOf(protocols);
        this.seedNodes = settings.SeedNodes;

        this.coordShutdown = CoordinatedShutdown.get(getContext().system());
        this.coordShutdown.addTask(CoordinatedShutdown.PhaseClusterExiting, "wait-exiting", () -> {
            if (selfExiting.isDone()) {
                return CompletableFuture.completedFuture(Done.done());
            }
            CompletableFuture<Done> waitExiting = new CompletableFuture<>();
            selfExiting.whenComplete((done, err) -> {
                if (err != null) waitExiting.completeExceptionally(err);
                else waitExiting.complete(done);
            });
            getSelf().tell(new InternalClusterAction.WaitForExiting(waitExiting), ActorRef.noSender);
            return waitExiting;
        });
        this.coordShutdown.addTask(CoordinatedShutdown.PhaseClusterExitingDone, "exiting-completed", () -> {
            if (cluster.isTerminated() || cluster.selfMember().status() == MemberStatus.Down) {
                return CompletableFuture.completedFuture(Done.done());
            }
            Duration timeout = coordShutdown.timeout(CoordinatedShutdown.PhaseClusterExitingDone);
            return Patterns.ask(getSelf(), InternalClusterAction.ExitingCompleted.INSTANCE, timeout)
                    .thenApply(ignored -> Done.done());
        });

        this.gossipTask = getContext().system().scheduler().scheduleWithFixedDelay(
                maxDuration(settings.PeriodicTasksInitialDelay, settings.GossipInterval),
                settings.GossipInterval,
                getSelf(),
                InternalClusterAction.GossipTick.INSTANCE,
                getContext().dispatcher(),
                getSelf());

        this.failureDetectorReaperTask = getContext().system().scheduler().scheduleWithFixedDelay(
                maxDuration(settings.PeriodicTasksInitialDelay, settings.UnreachableNodesReaperInterval),
                settings.UnreachableNodesReaperInterval,
                getSelf(),
                InternalClusterAction.ReapUnreachableTick.INSTANCE,
                getContext().dispatcher(),
                getSelf());

        this.leaderActionsTask = getContext().system().scheduler().scheduleWithFixedDelay(
                maxDuration(settings.PeriodicTasksInitialDelay, settings.LeaderActionsInterval),
                settings.LeaderActionsInterval,
                getSelf(),
                InternalClusterAction.LeaderActionsTick.INSTANCE,
                getContext().dispatcher(),
                getSelf());

        this.publishStatsTask = settings.PublishStatsInterval
                .filter(d -> !d.isZero() && !d.isNegative())
                .map(d -> getContext().system().scheduler().scheduleWithFixedDelay(
                        maxDuration(settings.PeriodicTasksInitialDelay, d),
                        d,
                        getSelf(),
                        InternalClusterAction.PublishStatsTick.INSTANCE,
                        getContext().dispatcher(),
                        getSelf()));
    }

    private static Duration maxDuration(Duration a, Duration b) {
        return a.compareTo(b) >= 0 ? a : b;
    }

    private Gossip latestGossip() {
        return membershipState.latestGossip();
    }

    private ActorSelection clusterCore(Address address) {
        return getContext().actorSelection(
                new RootActorPath(address).child("system").child("cluster").child("core").child("daemon"));
    }

    @Override
    public void preStart() {
        getContext().system().eventStream().subscribe(getSelf(), QuarantinedEvent.class);

        Optional<Props> downingPropsOpt = cluster.downingProvider().downingActorProps();
        if (downingPropsOpt.isPresent()) {
            Props props = downingPropsOpt.get();
            Props propsWithDispatcher = Deploy.NoDispatcherGiven.equals(props.dispatcher())
                    ? props.withDispatcher(getContext().props().dispatcher())
                    : props;
            getContext().actorOf(propsWithDispatcher, "downingProvider");
        } else {
            log().info("No downing-provider-class configured, manual cluster downing required");
        }

        if (seedNodes.isEmpty()) {
            log().info("No seed-nodes configured, manual cluster join required");
        } else {
            getSelf().tell(new InternalClusterAction.JoinSeedNodes(seedNodes), getSelf());
        }
    }

    @Override
    public void postStop() throws Exception {
        getContext().system().eventStream().unsubscribe(getSelf());
        gossipTask.cancel();
        failureDetectorReaperTask.cancel();
        leaderActionsTask.cancel();
        publishStatsTask.ifPresent(Cancellable::cancel);
        selfExiting.complete(Done.done());
        super.postStop();
    }

    @Override
    public Receive createReceive() {
        return uninitialized();
    }

    private Receive uninitialized() {
        return receiveBuilder()
                .match(InternalClusterAction.InitJoin.class, msg -> {
                    log().info("Received InitJoin message from [{}], but this node is not initialized yet",
                            getSender());
                    getSender().tell(new InternalClusterAction.InitJoinNack(selfAddress), getSelf());
                })
                .match(ClusterUserAction.JoinTo.class, msg -> join(msg.address()))
                .match(InternalClusterAction.JoinSeedNodes.class, msg -> {
                    resetJoinSeedNodesDeadline();
                    joinSeedNodes(msg.seedNodes());
                })
                .match(InternalClusterAction.SubscriptionMessage.class, msg -> publisher.tell(msg, getSender()))
                .match(InternalClusterAction.Welcome.class,
                        msg -> welcome(msg.from().address(), msg.from(), msg.gossip()))
                .match(InternalClusterAction.Tick.class, ignored -> {
                    if (isJoinSeedNodesDeadlineOverdue()) {
                        joinSeedNodesWasUnsuccessful();
                    }
                })
                .match(InternalClusterAction.WaitForExiting.class, this::onWaitForExiting)
                .match(InternalClusterAction.ExitingCompleted.class, ignored -> onExitingCompleted())
                .build();
    }

    private Receive tryingToJoin(Address joinWith, Long deadlineNanos) {
        return receiveBuilder()
                .match(InternalClusterAction.Welcome.class,
                        msg -> welcome(joinWith, msg.from(), msg.gossip()))
                .match(InternalClusterAction.InitJoin.class, msg -> {
                    log().info("Received InitJoin message from [{}], but this node is not a member yet", getSender());
                    getSender().tell(new InternalClusterAction.InitJoinNack(selfAddress), getSelf());
                })
                .match(ClusterUserAction.JoinTo.class, msg -> {
                    becomeUninitialized();
                    join(msg.address());
                })
                .match(InternalClusterAction.JoinSeedNodes.class, msg -> {
                    resetJoinSeedNodesDeadline();
                    becomeUninitialized();
                    joinSeedNodes(msg.seedNodes());
                })
                .match(InternalClusterAction.SubscriptionMessage.class, msg -> publisher.tell(msg, getSender()))
                .match(InternalClusterAction.Tick.class, ignored -> {
                    if (isJoinSeedNodesDeadlineOverdue()) {
                        joinSeedNodesWasUnsuccessful();
                    } else if (deadlineNanos != null && System.nanoTime() - deadlineNanos >= 0L) {
                        becomeUninitialized();
                        if (!seedNodes.isEmpty()) {
                            joinSeedNodes(seedNodes);
                        } else {
                            join(joinWith);
                        }
                    }
                })
                .match(InternalClusterAction.WaitForExiting.class, this::onWaitForExiting)
                .match(InternalClusterAction.ExitingCompleted.class, ignored -> onExitingCompleted())
                .build();
    }

    private Receive initialized() {
        return receiveBuilder()
                .match(InternalClusterAction.GossipEnvelope.class, this::receiveGossip)
                .match(InternalClusterAction.GossipStatus.class, this::receiveGossipStatus)
                .match(InternalClusterAction.GossipTick.class, ignored -> gossipTick())
                .match(InternalClusterAction.GossipSpeedupTick.class, ignored -> gossipSpeedupTick())
                .match(InternalClusterAction.ReapUnreachableTick.class, ignored -> reapUnreachableMembers())
                .match(InternalClusterAction.LeaderActionsTick.class, ignored -> leaderActions())
                .match(InternalClusterAction.PublishStatsTick.class, ignored -> publishInternalStats())
                .match(InternalClusterAction.InitJoin.class, msg -> {
                    log().info("Received InitJoin message from [{}] to [{}]", getSender(), selfAddress);
                    initJoin(msg.configOfJoiningNode());
                })
                .match(InternalClusterAction.Join.class,
                        msg -> joining(msg.node(), msg.roles(), msg.appVersion()))
                .match(ClusterUserAction.Down.class, msg -> downing(msg.address()))
                .match(ClusterUserAction.Leave.class, msg -> leaving(msg.address()))
                .match(ClusterUserAction.PrepareForShutdown.class, ignored -> startPrepareForShutdown())
                .match(InternalClusterAction.SendGossipTo.class, msg -> sendGossipTo(msg.address()))
                .match(InternalClusterAction.SubscriptionMessage.class, msg -> publisher.tell(msg, getSender()))
                .match(QuarantinedEvent.class,
                        ev -> quarantined(new UniqueAddress(ev.address(), ev.longUid())))
                .match(ClusterUserAction.JoinTo.class,
                        msg -> log().info("Trying to join [{}] when already part of a cluster, ignoring", msg.address()))
                .match(InternalClusterAction.JoinSeedNodes.class,
                        msg -> log().info("Trying to join seed nodes [{}] when already part of a cluster, ignoring",
                                msg.seedNodes()))
                .match(InternalClusterAction.ExitingConfirmed.class,
                        msg -> receiveExitingConfirmed(msg.node()))
                .match(InternalClusterAction.WaitForExiting.class, this::onWaitForExiting)
                .match(InternalClusterAction.ExitingCompleted.class, ignored -> onExitingCompleted())
                .build();
    }

    private void onWaitForExiting(InternalClusterAction.WaitForExiting msg) {
        if (latestGossip().members().isEmpty()) {
            msg.replyTo().complete(Done.done());
        }
    }

    private void onExitingCompleted() {
        exitingCompleted();
        getSender().tell(Done.done(), getSelf());
    }

    @Override
    public void unhandled(Object message) {
        if (message instanceof InternalClusterAction.Tick
                || message instanceof InternalClusterAction.GossipEnvelope
                || message instanceof InternalClusterAction.GossipStatus
                || message instanceof InternalClusterAction.ExitingConfirmed) {
            return;
        }
        super.unhandled(message);
    }

    private void resetJoinSeedNodesDeadline() {
        this.joinSeedNodesDeadlineNanos = settings.ShutdownAfterUnsuccessfulJoinSeedNodes
                .map(d -> System.nanoTime() + d.toNanos())
                .orElse(null);
    }

    private boolean isJoinSeedNodesDeadlineOverdue() {
        return joinSeedNodesDeadlineNanos != null && System.nanoTime() - joinSeedNodesDeadlineNanos >= 0L;
    }

    private void joinSeedNodesWasUnsuccessful() {
        log().warning(
                "Joining of seed-nodes [{}] was unsuccessful after configured "
                        + "shutdown-after-unsuccessful-join-seed-nodes [{}]. Running CoordinatedShutdown.",
                seedNodes,
                settings.ShutdownAfterUnsuccessfulJoinSeedNodes);
        joinSeedNodesDeadlineNanos = null;
        coordShutdown.run(CoordinatedShutdown.ClusterJoinUnsuccessfulReason.INSTANCE, Optional.empty());
    }

    private void becomeUninitialized() {
        stopSeedNodeProcess();
        getContext().become(uninitialized());
    }

    private void becomeInitialized() {
        String dispatcher = settings.UseDispatcher == null || settings.UseDispatcher.isEmpty()
                ? getContext().props().dispatcher()
                : settings.UseDispatcher;
        getContext().actorOf(
                ClusterHeartbeatSender.props(cluster).withDispatcher(dispatcher),
                "heartbeatSender");
        stopSeedNodeProcess();
        joinSeedNodesDeadlineNanos = null;
        getContext().become(initialized());
    }

    private void initJoin(Config joiningNodeConfig) {
        String joiningNodeVersion = joiningNodeConfig.hasPath("tapio.version")
                && joiningNodeConfig.getValue("tapio.version").valueType()
                        == com.typesafe.config.ConfigValueType.STRING
                ? joiningNodeConfig.getString("tapio.version")
                : "unknown";
        boolean configCheckUnsupportedByJoiningNode = joiningNodeConfig.isEmpty();

        MemberStatus selfStatus = latestGossip().member(selfUniqueAddress).status();
        if (MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(selfStatus)) {
            log().info("Sending InitJoinNack message from node [{}] to [{}] (version [{}])",
                    selfAddress, getSender(), joiningNodeVersion);
            getSender().tell(new InternalClusterAction.InitJoinNack(selfAddress), getSelf());
            return;
        }

        log().info("Sending InitJoinAck message from node [{}] to [{}] (version [{}])",
                selfAddress, getSender(), joiningNodeVersion);

        Config sysConfig = getContext().system().settings().config();
        List<String> allowedConfigPaths = JoinConfigCompatChecker.removeSensitiveKeys(sysConfig, settings);
        Config configWithoutSensitiveKeys = JoinConfigCompatChecker.filterWithKeys(allowedConfigPaths, sysConfig);

        InternalClusterAction.ConfigCheck configCheckReply;
        try {
            ConfigValidation validation = joinConfigCompatChecker.check(joiningNodeConfig, configWithoutSensitiveKeys);
            if (validation instanceof Valid) {
                if (configCheckUnsupportedByJoiningNode) {
                    configCheckReply = InternalClusterAction.ConfigCheckUnsupportedByJoiningNode.INSTANCE;
                } else {
                    List<String> nonSensitiveKeys =
                            JoinConfigCompatChecker.removeSensitiveKeys(joiningNodeConfig, settings);
                    Config clusterConfig = JoinConfigCompatChecker.filterWithKeys(
                            nonSensitiveKeys, configWithoutSensitiveKeys);
                    configCheckReply = new InternalClusterAction.CompatibleConfig(clusterConfig);
                }
            } else if (validation instanceof Invalid inv) {
                log().warning(
                        "Found incompatible settings when [{}] tried to join: {}. Joining version [{}].",
                        getSender().path().address(),
                        String.join(", ", inv.errorMessages()),
                        joiningNodeVersion);
                configCheckReply = configCheckUnsupportedByJoiningNode
                        ? InternalClusterAction.ConfigCheckUnsupportedByJoiningNode.INSTANCE
                        : InternalClusterAction.IncompatibleConfig.INSTANCE;
            } else {
                configCheckReply = InternalClusterAction.UncheckedConfig.INSTANCE;
            }
        } catch (Throwable ex) {
            if (!io.github.espen7.tapio.util.NonFatal.apply(ex)) throw ex;
            log().warning(
                    "Found incompatible settings when [{}] tried to join: {}. Joining version [{}].",
                    getSender().path().address(),
                    "Configuration compatibility check failed with " + ex.getClass().getName() + ": " + ex.getMessage(),
                    joiningNodeVersion);
            configCheckReply = configCheckUnsupportedByJoiningNode
                    ? InternalClusterAction.ConfigCheckUnsupportedByJoiningNode.INSTANCE
                    : InternalClusterAction.IncompatibleConfig.INSTANCE;
        }

        getSender().tell(new InternalClusterAction.InitJoinAck(selfAddress, configCheckReply), getSelf());
    }

    private void joinSeedNodes(List<Address> newSeedNodes) {
        if (newSeedNodes.isEmpty()) {
            return;
        }
        stopSeedNodeProcess();
        this.seedNodes = List.copyOf(newSeedNodes);
        if (newSeedNodes.size() == 1 && newSeedNodes.getFirst().equals(selfAddress)) {
            getSelf().tell(new ClusterUserAction.JoinTo(selfAddress), getSelf());
            this.seedNodeProcess = null;
            return;
        }
        String dispatcher = settings.UseDispatcher == null || settings.UseDispatcher.isEmpty()
                ? getContext().props().dispatcher()
                : settings.UseDispatcher;
        seedNodeProcessCounter += 1;
        if (newSeedNodes.getFirst().equals(selfAddress)) {
            this.seedNodeProcess = getContext().actorOf(
                    FirstSeedNodeProcess.props(cluster, newSeedNodes, joinConfigCompatChecker)
                            .withDispatcher(dispatcher),
                    "firstSeedNodeProcess-" + seedNodeProcessCounter);
        } else {
            this.seedNodeProcess = getContext().actorOf(
                    JoinSeedNodeProcess.props(cluster, newSeedNodes, joinConfigCompatChecker)
                            .withDispatcher(dispatcher),
                    "joinSeedNodeProcess-" + seedNodeProcessCounter);
        }
    }

    private void join(Address address) {
        if (!acceptedProtocols.contains(address.protocol())) {
            log().warning(
                    "Trying to join member with wrong protocol, but was ignored, expected any of {} but was [{}]",
                    acceptedProtocols, address.protocol());
            return;
        }
        if (!selfAddress.system().equals(address.system())) {
            log().warning(
                    "Trying to join member with wrong ActorSystem name, but was ignored, expected [{}] but was [{}]",
                    selfAddress.system(), address.system());
            return;
        }
        if (!latestGossip().members().isEmpty()) {
            throw new IllegalArgumentException("Join can only be done from empty state");
        }
        stopSeedNodeProcess();

        String appVersion = settings.AppVersion;
        if (address.equals(selfAddress)) {
            becomeInitialized();
            joining(selfUniqueAddress, cluster.selfRoles(), appVersion);
        } else {
            Duration retryAfter = settings.RetryUnsuccessfulJoinAfter;
            Long joinDeadlineNanos = (retryAfter != null && !retryAfter.isZero() && !retryAfter.isNegative())
                    ? System.nanoTime() + retryAfter.toNanos()
                    : null;
            getContext().become(tryingToJoin(address, joinDeadlineNanos));
            log().debug("Trying to join [{}]", address);
            clusterCore(address).tell(
                    new InternalClusterAction.Join(selfUniqueAddress, cluster.selfRoles(), appVersion),
                    getSelf());
        }
    }

    private void stopSeedNodeProcess() {
        if (seedNodeProcess != null) {
            getContext().stop(seedNodeProcess);
            seedNodeProcess = null;
        }
    }

    private void joining(UniqueAddress joiningNode, Set<String> roles, String appVersion) {
        if (preparingForShutdown) {
            log().info("Ignoring join request from [{}] as preparing for shutdown", joiningNode);
            return;
        }
        MemberStatus selfStatus = latestGossip().member(selfUniqueAddress).status();
        if (!acceptedProtocols.contains(joiningNode.address().protocol())) {
            log().warning(
                    "Member with wrong protocol tried to join, but was ignored, expected any of {} but was [{}]",
                    acceptedProtocols, joiningNode.address().protocol());
            return;
        }
        if (!selfAddress.system().equals(joiningNode.address().system())) {
            log().warning(
                    "Member with wrong ActorSystem name tried to join, but was ignored, expected [{}] but was [{}]",
                    selfAddress.system(), joiningNode.address().system());
            return;
        }
        if (MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(selfStatus)) {
            log().info("Trying to join [{}] to [{}] member, ignoring. Use a member that is Up instead.",
                    joiningNode, selfStatus);
            return;
        }

        NavigableSet<Member> localMembers = latestGossip().members();
        Member existingByAddr = null;
        for (Member m : localMembers) {
            if (m.address().equals(joiningNode.address())) {
                existingByAddr = m;
                break;
            }
        }
        if (existingByAddr != null) {
            if (existingByAddr.uniqueAddress().equals(joiningNode)) {
                log().info("Existing member [{}] is joining again.", existingByAddr);
                if (!joiningNode.equals(selfUniqueAddress)) {
                    getSender().tell(new InternalClusterAction.Welcome(selfUniqueAddress, latestGossip()), getSelf());
                }
            } else {
                log().info("New incarnation of existing member [{}] is trying to join. "
                        + "Existing will be removed from the cluster and then new member will be allowed to join.",
                        existingByAddr);
                if (existingByAddr.status() != MemberStatus.Down) {
                    Reachability newReachability = latestGossip().overview().reachability()
                            .terminated(selfUniqueAddress, existingByAddr.uniqueAddress());
                    updateLatestGossip(latestGossip().withReachability(newReachability));
                    downing(existingByAddr.address());
                }
            }
            return;
        }

        cluster.failureDetector().remove(joiningNode.address());
        TreeSet<Member> newMembers = new TreeSet<>(Member.ORDERING);
        newMembers.addAll(localMembers);
        newMembers.add(Member.create(joiningNode, roles, appVersion));
        newMembers.add(Member.create(selfUniqueAddress, cluster.selfRoles(), settings.AppVersion));
        updateLatestGossip(latestGossip().withMembers(newMembers));

        if (joiningNode.equals(selfUniqueAddress)) {
            log().info("Node [{}] is JOINING itself (with roles [{}], version [{}]) and forming new cluster",
                    joiningNode.address(), String.join(", ", roles), appVersion);
            if (localMembers.isEmpty()) {
                leaderActions();
            }
        } else {
            log().info("Node [{}] is JOINING, roles [{}], version [{}]",
                    joiningNode.address(), String.join(", ", roles), appVersion);
            getSender().tell(new InternalClusterAction.Welcome(selfUniqueAddress, latestGossip()), getSelf());
        }
        publishMembershipState();
    }

    private void welcome(Address joinWith, UniqueAddress from, Gossip gossip) {
        if (!latestGossip().members().isEmpty()) {
            throw new IllegalArgumentException("Join can only be done from empty state");
        }
        if (!joinWith.equals(from.address())) {
            log().info("Ignoring welcome from [{}] when trying to join with [{}]", from.address(), joinWith);
            return;
        }
        membershipState = membershipState.copy(gossip).seen();
        log().info("Welcome from [{}]", from.address());
        publishMembershipState();
        detectPrepareForShutdown();
        if (!from.equals(selfUniqueAddress)) {
            gossipTo(from, getSender());
        }
        becomeInitialized();
    }

    private boolean isSelfTerminatingInGossip() {
        return latestGossip().hasMember(selfUniqueAddress)
                && MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(
                        latestGossip().member(selfUniqueAddress).status());
    }

    private void detectPrepareForShutdown() {
        boolean selfTerminating = isSelfTerminatingInGossip();
        if (!preparingForShutdown) {
            boolean anyPreparing = latestGossip().members().stream()
                    .anyMatch(m -> MembershipState.PREPARE_FOR_SHUTDOWN_STATES.contains(m.status()));
            if (anyPreparing) {
                log().debug("Detected full cluster shutdown");
                if (selfTerminating) {
                    preparingForShutdown = true;
                } else {
                    startPrepareForShutdown();
                }
            }
        } else if (!selfTerminating && latestGossip().members().stream()
                .anyMatch(m -> MembershipState.ALLOWED_TO_PREPARE_TO_SHUTDOWN.contains(m.status()))) {
            startPrepareForShutdown();
        }
    }

    private void startPrepareForShutdown() {
        preparingForShutdown = true;
        Set<Member> changedMembers = new HashSet<>();
        for (Member m : latestGossip().members()) {
            if (MembershipState.ALLOWED_TO_PREPARE_TO_SHUTDOWN.contains(m.status())) {
                changedMembers.add(m.copy(MemberStatus.PreparingForShutdown));
            }
        }
        if (!changedMembers.isEmpty()) {
            updateLatestGossip(latestGossip().update(changedMembers));
            for (Member m : changedMembers) {
                log().info("Preparing for shutdown [{}] as [{}]", m.address(), MemberStatus.PreparingForShutdown);
            }
            publishMembershipState();
            gossip();
        }
    }

    private void leaving(Address address) {
        for (Member existingMember : latestGossip().members()) {
            if (existingMember.address().equals(address)) {
                MemberStatus s = existingMember.status();
                if (s == MemberStatus.Joining || s == MemberStatus.WeaklyUp || s == MemberStatus.Up
                        || s == MemberStatus.PreparingForShutdown || s == MemberStatus.ReadyForShutdown) {
                    TreeSet<Member> nextMembers = new TreeSet<>(Member.ORDERING);
                    nextMembers.addAll(latestGossip().members());
                    nextMembers.remove(existingMember);
                    nextMembers.add(existingMember.copy(MemberStatus.Leaving));
                    updateLatestGossip(latestGossip().withMembers(nextMembers));
                    log().info("Marked address [{}] as [{}]", address, MemberStatus.Leaving);
                    publishMembershipState();
                    gossip();
                }
                break;
            }
        }
    }

    private void exitingCompleted() {
        log().info("Exiting completed");
        exitingTasksInProgress = false;
        exitingTasksCompleted = true;
        if (membershipState.selfMember().status() != MemberStatus.Removed) {
            membershipState = membershipState.seen();
            publishMembershipState();
            gossipRandomN(NumberOfGossipsBeforeShutdownWhenLeaderExits);

            NavigableSet<Member> membersExceptSelf = new TreeSet<>(Member.ORDERING);
            for (Member m : latestGossip().members()) {
                if (!m.uniqueAddress().equals(selfUniqueAddress)) {
                    membersExceptSelf.add(m);
                }
            }
            membershipState.leaderOf(membersExceptSelf).ifPresent(node1 -> {
                clusterCore(node1.address()).tell(
                        new InternalClusterAction.ExitingConfirmed(selfUniqueAddress), getSelf());
                NavigableSet<Member> remaining = new TreeSet<>(Member.ORDERING);
                for (Member m : membersExceptSelf) {
                    if (!m.uniqueAddress().equals(node1)) {
                        remaining.add(m);
                    }
                }
                membershipState.leaderOf(remaining).ifPresent(node2 ->
                        clusterCore(node2.address()).tell(
                                new InternalClusterAction.ExitingConfirmed(selfUniqueAddress), getSelf()));
            });
        }
        shutdown();
    }

    private void receiveExitingConfirmed(UniqueAddress node) {
        log().info("Exiting confirmed [{}]", node.address());
        exitingConfirmed.add(node);
    }

    private void cleanupExitingConfirmed() {
        if (!exitingConfirmed.isEmpty()) {
            Set<UniqueAddress> present = latestGossip().members().stream()
                    .map(Member::uniqueAddress)
                    .collect(Collectors.toSet());
            exitingConfirmed.retainAll(present);
        }
    }

    private void shutdown() {
        cluster.shutdown();
    }

    private void downing(Address address) {
        Gossip localGossip = latestGossip();
        Reachability localReachability = membershipState.dcReachability();
        Member target = null;
        for (Member m : localGossip.members()) {
            if (m.address().equals(address)) {
                target = m;
                break;
            }
        }
        if (target == null) {
            log().info("Ignoring down of unknown node [{}]", address);
            return;
        }
        if (target.status() == MemberStatus.Down) {
            return;
        }
        if (localReachability.isReachable(target.uniqueAddress())) {
            log().info("Marking node [{}] as [{}]", target.address(), MemberStatus.Down);
        } else {
            log().info("Marking unreachable node [{}] as [{}]", target.address(), MemberStatus.Down);
        }
        updateLatestGossip(localGossip.markAsDown(target));
        publishMembershipState();
        if (address.equals(selfAddress)) {
            gossipRandomN(MaxGossipsBeforeShuttingDownMyself);
        } else {
            gossipTo(target.uniqueAddress());
        }
    }

    private void quarantined(UniqueAddress node) {
        Gossip localGossip = latestGossip();
        if (localGossip.hasMember(node)) {
            Reachability newReach = localGossip.overview().reachability().terminated(selfUniqueAddress, node);
            updateLatestGossip(localGossip.withReachability(newReach));
            log().warning(
                    "Marking node as TERMINATED [{}], due to quarantine. Node roles [{}]. "
                            + "It must still be marked as down before it's removed.",
                    node.address(), String.join(",", cluster.selfRoles()));
            publishMembershipState();
        }
    }

    private void receiveGossipStatus(InternalClusterAction.GossipStatus status) {
        UniqueAddress from = status.from();
        if (!latestGossip().hasMember(from)) {
            gossipLogger.debug("Ignoring received gossip status from unknown [{}]", from);
            return;
        }
        if (!latestGossip().isReachable(selfUniqueAddress, from)) {
            gossipLogger.debug("Ignoring received gossip status from unreachable [{}]", from);
            return;
        }
        byte[] localSeenDigest = latestGossip().seenDigest();
        byte[] remoteSeenDigest = status.seenDigest();
        boolean seenSame = (remoteSeenDigest.length == 0 || localSeenDigest.length == 0)
                || java.util.Arrays.equals(remoteSeenDigest, localSeenDigest);
        if (!seenSame) {
            gossipTo(from, getSender());
        } else {
            switch (status.version().compareTo(latestGossip().version())) {
                case Same -> { }
                case After -> gossipStatusTo(from, getSender());
                case Before, Concurrent -> gossipTo(from, getSender());
            }
        }
    }

    private enum ReceiveGossipType {
        Ignored, Older, Newer, Same, Merge
    }

    private ReceiveGossipType receiveGossip(InternalClusterAction.GossipEnvelope envelope) {
        UniqueAddress from = envelope.from();
        Gossip remoteGossip = envelope.gossip();
        Gossip localGossip = latestGossip();

        if (remoteGossip == Gossip.EMPTY) {
            gossipLogger.debug("Ignoring received gossip from [{}] to protect against overload", from);
            return ReceiveGossipType.Ignored;
        }
        if (!envelope.to().equals(selfUniqueAddress)) {
            gossipLogger.info("Ignoring received gossip intended for someone else, from [{}] to [{}]",
                    from.address(), envelope.to());
            return ReceiveGossipType.Ignored;
        }
        if (!localGossip.hasMember(from)) {
            gossipLogger.info("Ignoring received gossip from unknown [{}]", from);
            return ReceiveGossipType.Ignored;
        }
        if (!localGossip.isReachable(selfUniqueAddress, from)) {
            gossipLogger.info("Ignoring received gossip from unreachable [{}]", from);
            return ReceiveGossipType.Ignored;
        }
        if (!remoteGossip.hasMember(selfUniqueAddress)) {
            gossipLogger.info("Ignoring received gossip that does not contain myself, from [{}]", from);
            return ReceiveGossipType.Ignored;
        }

        VectorClock.Ordering comparison = remoteGossip.version().compareTo(localGossip.version());
        Gossip winningGossip;
        boolean talkback;
        ReceiveGossipType gossipType;

        switch (comparison) {
            case Same -> {
                if (sameGossipState(remoteGossip, localGossip)) {
                    talkback = !exitingTasksInProgress && !remoteGossip.seenByNode(selfUniqueAddress);
                    winningGossip = remoteGossip.mergeSeen(localGossip);
                    gossipType = ReceiveGossipType.Same;
                } else {
                    winningGossip = mergeConflictingGossips(remoteGossip, localGossip);
                    talkback = true;
                    gossipType = ReceiveGossipType.Merge;
                }
            }
            case Before -> {
                winningGossip = localGossip;
                talkback = true;
                gossipType = ReceiveGossipType.Older;
            }
            case After -> {
                talkback = !exitingTasksInProgress && !remoteGossip.seenByNode(selfUniqueAddress);
                winningGossip = remoteGossip;
                gossipType = ReceiveGossipType.Newer;
            }
            case Concurrent -> {
                winningGossip = mergeConflictingGossips(remoteGossip, localGossip);
                talkback = true;
                gossipType = ReceiveGossipType.Merge;
            }
            default -> throw new IllegalStateException("Unexpected ordering: " + comparison);
        }

        membershipState = membershipState.copy(
                exitingTasksInProgress ? winningGossip : winningGossip.seen(selfUniqueAddress));

        for (Member node : latestGossip().members()) {
            if (!localGossip.hasMember(node.uniqueAddress())) {
                cluster.failureDetector().remove(node.address());
            }
        }

        if (settings.VerboseGossipLogging && comparison == VectorClock.Ordering.Concurrent) {
            gossipLogger.debug("Merged concurrent gossip from [{}]", from);
        }

        if (statsEnabled) {
            gossipStats = switch (gossipType) {
                case Merge -> gossipStats.incrementMergeCount();
                case Same -> gossipStats.incrementSameCount();
                case Newer -> gossipStats.incrementNewerCount();
                case Older -> gossipStats.incrementOlderCount();
                case Ignored -> gossipStats;
            };
        }

        MemberStatus selfStatus = latestGossip().member(selfUniqueAddress).status();
        boolean startingExiting = selfStatus == MemberStatus.Exiting && canStartExiting();
        publishMembershipState(startingExiting);

        if (startingExiting) {
            exitingTasksInProgress = true;
            if (coordShutdown.shutdownReason().isEmpty()) {
                log().info("Exiting, starting coordinated shutdown");
            }
            coordShutdown.run(CoordinatedShutdown.ClusterLeavingReason.INSTANCE, Optional.empty());
        }

        detectPrepareForShutdown();

        if (selfStatus == MemberStatus.Down
                && localGossip.member(selfUniqueAddress).status() != MemberStatus.Down) {
            log().warning("Received gossip where this member has been downed, from [{}]", from.address());
            shutdownSelfWhenDown();
        }

        if (talkback) {
            gossipTo(from, getSender());
        }
        return gossipType;
    }

    private void gossipTick() {
        gossip();
        if (isGossipSpeedupNeeded()) {
            Duration oneThird = settings.GossipInterval.dividedBy(3);
            Duration twoThirds = settings.GossipInterval.multipliedBy(2).dividedBy(3);
            if (!oneThird.isZero()) {
                getContext().system().scheduler().scheduleOnce(
                        oneThird, getSelf(), InternalClusterAction.GossipSpeedupTick.INSTANCE,
                        getContext().dispatcher(), getSelf());
            }
            if (!twoThirds.isZero()) {
                getContext().system().scheduler().scheduleOnce(
                        twoThirds, getSelf(), InternalClusterAction.GossipSpeedupTick.INSTANCE,
                        getContext().dispatcher(), getSelf());
            }
        }
    }

    private void gossipSpeedupTick() {
        if (isGossipSpeedupNeeded()) {
            gossip();
        }
    }

    private boolean isGossipSpeedupNeeded() {
        return membershipState.isGossipSpeedupNeeded();
    }

    private void gossipRandomN(int n) {
        if (!isSingletonCluster() && n > 0) {
            for (UniqueAddress peer : gossipTargetSelector.randomNodesForFullGossip(membershipState, n)) {
                gossipTo(peer);
            }
        }
    }

    private void gossip() {
        if (isSingletonCluster()) {
            return;
        }
        gossipTargetSelector.gossipTarget(membershipState).ifPresent(peer -> {
            if (!membershipState.isInSameDc(peer) || latestGossip().seenByNode(peer)) {
                gossipStatusTo(peer);
            } else {
                gossipTo(peer);
            }
        });
    }

    private void leaderActions() {
        if (membershipState.isLeader(selfUniqueAddress)) {
            if (!isCurrentlyLeader) {
                log().info("is the new leader among reachable nodes (more leaders may exist)");
                isCurrentlyLeader = true;
            }
            int firstNotice = 20;
            int periodicNotice = 60;
            if (membershipState.convergence(exitingConfirmed)) {
                if (leaderActionCounter >= firstNotice) {
                    log().info("Leader can perform its duties again");
                }
                leaderActionCounter = 0;
                leaderActionsOnConvergence();
            } else {
                leaderActionCounter += 1;
                if (settings.AllowWeaklyUpMembers
                        && settings.LeaderActionsInterval.multipliedBy(leaderActionCounter)
                                .compareTo(settings.WeaklyUpAfter) >= 0
                        && !preparingForShutdown) {
                    moveJoiningToWeaklyUp();
                }
                if (leaderActionCounter == firstNotice || leaderActionCounter % periodicNotice == 0) {
                    String memberSummary = latestGossip().members().stream()
                            .filter(m -> m.dataCenter().equals(selfDc))
                            .map(m -> m.address() + " " + m.status() + " seen="
                                    + latestGossip().seenByNode(m.uniqueAddress()))
                            .collect(Collectors.joining(", "));
                    log().info("Leader can currently not perform its duties, reachability status: [{}], member status: [{}]",
                            membershipState.dcReachabilityExcludingDownedObservers(), memberSummary);
                }
            }
        } else if (isCurrentlyLeader) {
            log().info("is no longer leader");
            isCurrentlyLeader = false;
        }
        cleanupExitingConfirmed();
        checkForPrepareForShutdown();
        shutdownSelfWhenDown();
    }

    private Gossip mergeConflictingGossips(Gossip remoteGossip, Gossip localGossip) {
        Gossip prunedLocal = localGossip;
        for (Member m : localGossip.members()) {
            if (MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(m.status())
                    && !remoteGossip.hasMember(m.uniqueAddress())) {
                gossipLogger.debug("Pruned conflicting local gossip: {}", m);
                prunedLocal = prunedLocal.prune(Gossip.vclockName(m.uniqueAddress()));
            }
        }
        Gossip prunedRemote = remoteGossip;
        for (Member m : remoteGossip.members()) {
            if (MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(m.status())
                    && !localGossip.hasMember(m.uniqueAddress())) {
                gossipLogger.debug("Pruned conflicting remote gossip: {}", m);
                prunedRemote = prunedRemote.prune(Gossip.vclockName(m.uniqueAddress()));
            }
        }
        Gossip merged = prunedRemote.merge(prunedLocal);
        if (isVClockPruningCollision(merged, remoteGossip) || isVClockPruningCollision(merged, localGossip)) {
            return merged.incrementVersion(vclockNode);
        }
        return merged;
    }

    private static boolean isVClockPruningCollision(Gossip merged, Gossip input) {
        VectorClock.Ordering cmp = merged.version().compareTo(input.version());
        return (cmp == VectorClock.Ordering.Same || cmp == VectorClock.Ordering.Before)
                && !sameGossipState(merged, input);
    }

    private static boolean sameGossipState(Gossip a, Gossip b) {
        return sameMembers(a.members(), b.members())
                && a.tombstones().equals(b.tombstones())
                && a.overview().reachability().equals(b.overview().reachability());
    }

    private static boolean sameMembers(NavigableSet<Member> a, NavigableSet<Member> b) {
        if (a.size() != b.size()) {
            return false;
        }
        var itA = a.iterator();
        var itB = b.iterator();
        while (itA.hasNext()) {
            Member m1 = itA.next();
            Member m2 = itB.next();
            if (!m1.uniqueAddress().equals(m2.uniqueAddress())
                    || m1.status() != m2.status()
                    || m1.upNumber() != m2.upNumber()
                    || !m1.roles().equals(m2.roles())
                    || !m1.appVersion().equals(m2.appVersion())) {
                return false;
            }
        }
        return true;
    }

    private void checkForPrepareForShutdown() {
        boolean selfTerminating = isSelfTerminatingInGossip();
        if (!preparingForShutdown
                && latestGossip().members().stream()
                        .anyMatch(m -> MembershipState.PREPARE_FOR_SHUTDOWN_STATES.contains(m.status()))) {
            log().debug("Detected full cluster shutdown");
            if (selfTerminating) {
                preparingForShutdown = true;
            } else {
                getSelf().tell(ClusterUserAction.PrepareForShutdown.INSTANCE, getSelf());
            }
        } else if (preparingForShutdown && !selfTerminating
                && latestGossip().members().stream()
                        .anyMatch(m -> MembershipState.ALLOWED_TO_PREPARE_TO_SHUTDOWN.contains(m.status()))) {
            log().debug("Detected full cluster shutdown");
            getSelf().tell(ClusterUserAction.PrepareForShutdown.INSTANCE, getSelf());
        }
    }

    private void shutdownSelfWhenDown() {
        if (latestGossip().member(selfUniqueAddress).status() != MemberStatus.Down) {
            return;
        }
        Set<UniqueAddress> unreachable = membershipState.dcReachability().allUnreachableOrTerminated();
        boolean allDownedSeenOrUnreachable = true;
        for (Member m : membershipState.dcMembers()) {
            if (m.status() == MemberStatus.Down) {
                UniqueAddress ua = m.uniqueAddress();
                if (!unreachable.contains(ua) && !latestGossip().seenByNode(ua)) {
                    allDownedSeenOrUnreachable = false;
                    break;
                }
            }
        }
        if (selfDownCounter >= MaxTicksBeforeShuttingDownMyself || allDownedSeenOrUnreachable) {
            log().info("Node has been marked as DOWN. Shutting down myself");
            gossipRandomN(MaxGossipsBeforeShuttingDownMyself);
            shutdown();
        } else {
            selfDownCounter += 1;
        }
    }

    private boolean isMinNrOfMembersFulfilled() {
        if (latestGossip().members().size() < settings.MinNrOfMembers) {
            return false;
        }
        for (var entry : settings.MinNrOfMembersOfRole.entrySet()) {
            String role = entry.getKey();
            int threshold = entry.getValue();
            long count = latestGossip().members().stream().filter(m -> m.hasRole(role)).count();
            if (count < threshold) {
                return false;
            }
        }
        return true;
    }

    private void leaderActionsOnConvergence() {
        Set<Member> removedUnreachable = new HashSet<>();
        for (UniqueAddress node : membershipState.dcReachability().allUnreachableOrTerminated()) {
            Member m = latestGossip().member(node);
            if (m.dataCenter().equals(selfDc)
                    && MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(m.status())) {
                removedUnreachable.add(m);
            }
        }

        Set<UniqueAddress> removedExitingConfirmed = new HashSet<>();
        for (UniqueAddress n : exitingConfirmed) {
            Member m = latestGossip().member(n);
            if (m.dataCenter().equals(selfDc) && m.status() == MemberStatus.Exiting) {
                removedExitingConfirmed.add(n);
            }
        }

        Set<Member> removedOtherDc = new HashSet<>();
        if (latestGossip().isMultiDc()) {
            for (Member m : latestGossip().members()) {
                if (!m.dataCenter().equals(selfDc)
                        && MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(m.status())) {
                    removedOtherDc.add(m);
                }
            }
        }

        boolean enoughMembers = isMinNrOfMembersFulfilled();
        int upNumber = 0;
        Set<Member> changedMembers = new HashSet<>();
        for (Member m : latestGossip().members()) {
            if (!m.dataCenter().equals(selfDc)) {
                continue;
            }
            if ((m.status() == MemberStatus.Joining || m.status() == MemberStatus.WeaklyUp)
                    && enoughMembers && !preparingForShutdown) {
                if (upNumber == 0) {
                    Member youngest = membershipState.youngestMember();
                    upNumber = 1 + (youngest.upNumber() == Integer.MAX_VALUE ? 0 : youngest.upNumber());
                } else {
                    upNumber += 1;
                }
                changedMembers.add(m.copyUp(upNumber));
            } else if (m.status() == MemberStatus.Leaving) {
                changedMembers.add(m.copy(MemberStatus.Exiting));
            } else if (m.status() == MemberStatus.PreparingForShutdown) {
                changedMembers.add(m.copy(MemberStatus.ReadyForShutdown));
            }
        }

        Gossip updatedGossip = latestGossip();
        if (!removedUnreachable.isEmpty() || !removedExitingConfirmed.isEmpty()
                || !changedMembers.isEmpty() || !removedOtherDc.isEmpty()) {
            Set<UniqueAddress> removed = new HashSet<>(removedExitingConfirmed);
            for (Member m : removedUnreachable) {
                removed.add(m.uniqueAddress());
            }
            for (Member m : removedOtherDc) {
                removed.add(m.uniqueAddress());
            }

            long nowMillis = System.currentTimeMillis();
            Gossip newGossip = latestGossip().update(changedMembers).removeAll(removed, nowMillis);

            exitingConfirmed.removeAll(removedExitingConfirmed);

            for (Member m : changedMembers) {
                log().info("Leader is moving node [{}] to [{}]", m.address(), m.status());
            }
            for (Member m : removedUnreachable) {
                String statusStr = m.status() == MemberStatus.Exiting ? "exiting" : "unreachable";
                log().info("Leader is removing {} node [{}]", statusStr, m.address());
            }
            for (UniqueAddress n : removedExitingConfirmed) {
                log().info("Leader is removing confirmed Exiting node [{}]", n.address());
            }
            for (Member m : removedOtherDc) {
                log().info("Leader is removing {} node [{}] in DC [{}]", m.status(), m.address(), m.dataCenter());
            }

            updatedGossip = newGossip;
        }

        Gossip pruned = updatedGossip.pruneTombstones(
                System.currentTimeMillis() - settings.PruneGossipTombstonesAfter.toMillis());
        if (pruned != latestGossip()) {
            boolean startingExiting = canStartExiting()
                    && pruned.member(selfUniqueAddress).status() == MemberStatus.Exiting;
            if (startingExiting) {
                exitingTasksInProgress = true;
                if (coordShutdown.shutdownReason().isEmpty()) {
                    log().info("Exiting (leader), starting coordinated shutdown");
                }
                coordShutdown.run(CoordinatedShutdown.ClusterLeavingReason.INSTANCE, Optional.empty());
            }
            updateLatestGossip(pruned);
            publishMembershipState(startingExiting);
            Set<Member> newlyExiting = changedMembers.stream()
                    .filter(m -> m.status() == MemberStatus.Exiting)
                    .collect(Collectors.toSet());
            gossipExitingMembersToOldest(newlyExiting);
        }
    }

    private void gossipExitingMembersToOldest(Set<Member> exitingMembers) {
        Set<Member> targets = membershipState.gossipTargetsForExitingMembers(exitingMembers);
        if (!targets.isEmpty()) {
            for (Member target : targets) {
                gossipTo(target.uniqueAddress());
            }
        }
    }

    private void moveJoiningToWeaklyUp() {
        Gossip localGossip = latestGossip();
        boolean enoughMembers = isMinNrOfMembersFulfilled();
        Set<Member> changedMembers = new HashSet<>();
        Reachability reach = membershipState.dcReachabilityExcludingDownedObservers();
        for (Member m : localGossip.members()) {
            if (m.dataCenter().equals(selfDc) && m.status() == MemberStatus.Joining
                    && enoughMembers && reach.isReachable(m.uniqueAddress())) {
                changedMembers.add(m.copy(MemberStatus.WeaklyUp));
            }
        }
        if (!changedMembers.isEmpty()) {
            updateLatestGossip(localGossip.update(changedMembers));
            for (Member m : changedMembers) {
                log().info("Leader is moving node [{}] to [{}]", m.address(), m.status());
            }
            publishMembershipState();
        }
    }

    private void reapUnreachableMembers() {
        if (isSingletonCluster()) {
            return;
        }
        Gossip localGossip = latestGossip();
        GossipOverview localOverview = localGossip.overview();
        Reachability currentReach = localOverview.reachability();

        Set<Member> newlyUnreachable = new HashSet<>();
        for (Member member : localGossip.members()) {
            if (member.uniqueAddress().equals(selfUniqueAddress)) {
                continue;
            }
            Reachability.ReachabilityStatus status = currentReach.status(selfUniqueAddress, member.uniqueAddress());
            if (status == Reachability.ReachabilityStatus.Unreachable
                    || status == Reachability.ReachabilityStatus.Terminated) {
                continue;
            }
            if (!cluster.failureDetector().isAvailable(member.address())) {
                newlyUnreachable.add(member);
            }
        }

        Set<Member> newlyReachable = new HashSet<>();
        for (UniqueAddress node : currentReach.allUnreachableFrom(selfUniqueAddress)) {
            if (!node.equals(selfUniqueAddress) && cluster.failureDetector().isAvailable(node.address())) {
                newlyReachable.add(localGossip.member(node));
            }
        }

        if (!newlyUnreachable.isEmpty() || !newlyReachable.isEmpty()) {
            Reachability nextReach = currentReach;
            for (Member m : newlyUnreachable) {
                nextReach = nextReach.unreachable(selfUniqueAddress, m.uniqueAddress());
            }
            for (Member m : newlyReachable) {
                nextReach = nextReach.reachable(selfUniqueAddress, m.uniqueAddress());
            }
            if (nextReach != currentReach) {
                updateLatestGossip(localGossip.withReachability(nextReach));
                for (Member node : newlyUnreachable) {
                    if (node.status() == MemberStatus.Exiting) {
                        log().info("Marking exiting node(s) as UNREACHABLE [{}]. This is expected and they will be removed.",
                                node);
                    } else {
                        log().warning("Marking node as UNREACHABLE [{}].", node);
                    }
                }
                for (Member node : newlyReachable) {
                    log().info("Marking node as REACHABLE [{}].", node);
                }
                publishMembershipState();
            }
        }
    }

    private boolean isSingletonCluster() {
        return latestGossip().isSingletonCluster();
    }

    private void sendGossipTo(Address address) {
        for (Member m : latestGossip().members()) {
            if (m.address().equals(address)) {
                gossipTo(m.uniqueAddress());
            }
        }
    }

    private void gossipTo(UniqueAddress node) {
        if (membershipState.validNodeForGossip(node)) {
            clusterCore(node.address()).tell(
                    new InternalClusterAction.GossipEnvelope(selfUniqueAddress, node, latestGossip()),
                    getSelf());
        }
    }

    private void gossipTo(UniqueAddress node, ActorRef destination) {
        if (membershipState.validNodeForGossip(node)) {
            destination.tell(
                    new InternalClusterAction.GossipEnvelope(selfUniqueAddress, node, latestGossip()),
                    getSelf());
        }
    }

    private void gossipStatusTo(UniqueAddress node, ActorRef destination) {
        if (membershipState.validNodeForGossip(node)) {
            destination.tell(
                    new InternalClusterAction.GossipStatus(
                            selfUniqueAddress, latestGossip().version(), latestGossip().seenDigest()),
                    getSelf());
        }
    }

    private void gossipStatusTo(UniqueAddress node) {
        if (membershipState.validNodeForGossip(node)) {
            clusterCore(node.address()).tell(
                    new InternalClusterAction.GossipStatus(
                            selfUniqueAddress, latestGossip().version(), latestGossip().seenDigest()),
                    getSelf());
        }
    }

    private void updateLatestGossip(Gossip gossip) {
        Gossip versionedGossip = gossip.incrementVersion(vclockNode);
        Gossip newGossip = exitingTasksInProgress
                ? versionedGossip.clearSeen()
                : versionedGossip.onlySeen(selfUniqueAddress);
        membershipState = membershipState.copy(newGossip);
    }

    private void publishMembershipState() {
        publishMembershipState(false);
    }

    private void publishMembershipState(boolean completeSelfExiting) {
        cluster.readView().refresh(latestGossip(), selfUniqueAddress, selfDc);
        if (completeSelfExiting) {
            publisher.tell(new InternalClusterAction.PublishChangesAndCompleteExiting(membershipState, selfExiting),
                    getSelf());
        } else {
            publisher.tell(new InternalClusterAction.PublishChanges(membershipState), getSelf());
        }
        if (settings.PublishStatsInterval.isPresent() && settings.PublishStatsInterval.get().isZero()) {
            publishInternalStats();
        }
    }

    private void publishInternalStats() {
        int seenLatest = 0;
        for (Member m : latestGossip().members()) {
            if (latestGossip().seenByNode(m.uniqueAddress())) {
                seenLatest++;
            }
        }
        VectorClockStats vclockStats = new VectorClockStats(latestGossip().version().versions().size(), seenLatest);
        publisher.tell(new InternalClusterAction.PublishEvent(
                new ClusterEvent.CurrentInternalStats(gossipStats, vclockStats)), getSelf());
    }
}
