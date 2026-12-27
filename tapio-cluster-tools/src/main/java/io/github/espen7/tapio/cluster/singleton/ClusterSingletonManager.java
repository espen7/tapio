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
package io.github.espen7.tapio.cluster.singleton;

import io.github.espen7.tapio.Done;
import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.CoordinatedShutdown;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.MemberStatus;
import io.github.espen7.tapio.coordination.lease.Lease;
import io.github.espen7.tapio.coordination.lease.LeaseProvider;
import io.github.espen7.tapio.coordination.lease.LeaseUsageSettings;
import io.github.espen7.tapio.dispatch.Dispatchers;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;

import java.time.Duration;
import java.util.Comparator;
import java.util.HashSet;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 在集群中最老的匹配节点上托管唯一单例 Actor，并通过 HandOver 握手协议在主节点迁移时确保旧单例先停止再启动新单例。
 */
public final class ClusterSingletonManager extends AbstractLoggingActor
        implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {

    /** INTERNAL API：新最老节点向旧最老节点发起接管请求。 */
    @InternalApi
    public enum HandOverToMe implements ClusterSingletonMessage, DeadLetterSuppression {
        INSTANCE
    }

    /** INTERNAL API：旧最老节点确认正在停止旧单例。 */
    @InternalApi
    public enum HandOverInProgress implements ClusterSingletonMessage {
        INSTANCE
    }

    /** INTERNAL API：旧最老节点通知旧单例已彻底终止，可以启动新单例。 */
    @InternalApi
    public enum HandOverDone implements ClusterSingletonMessage {
        INSTANCE
    }

    /** INTERNAL API：旧最老节点在退位时主动通知新最老节点接管。 */
    @InternalApi
    public enum TakeOverFromMe implements ClusterSingletonMessage, DeadLetterSuppression {
        INSTANCE
    }

    /** INTERNAL API：内部辅助消息类型。 */
    @InternalApi
    public static final class Internal {
        private Internal() {
        }

        /** 区分正常停止与租约丢失停止的双消息包装。 */
        @InternalApi
        public record TerminationMessages(Object normal, Object leaseLost)
                implements NoSerializationVerificationNeeded {
        }
    }

    private enum State {
        START,
        YOUNGER,
        BECOMING_OLDEST,
        ACQUIRING_LEASE,
        OLDEST,
        WAS_OLDEST,
        HANDING_OVER,
        STOPPING,
        END
    }

    private record HandOverRetry(int count) implements DeadLetterSuppression {
    }

    private record TakeOverRetry(int count) implements DeadLetterSuppression {
    }

    private record DelayedMemberRemoved(Member member) implements NoSerializationVerificationNeeded {
    }

    private enum SelfExiting implements NoSerializationVerificationNeeded {
        INSTANCE
    }

    private record AcquireLeaseCompleted(long attempt, boolean acquired, Throwable failure)
            implements DeadLetterSuppression {
    }

    private enum LeaseRetry implements DeadLetterSuppression {
        INSTANCE
    }

    private record AcquiredLeaseLost(long attempt, Optional<Throwable> reason)
            implements DeadLetterSuppression {
    }

    private record PendingLeaseReleasesCompleted(long id) implements DeadLetterSuppression {
    }

    private static final long NO_LEASE_ACQUIRE_ATTEMPT = 0L;
    private static final AtomicLong nextGlobalLeaseAcquireAttempt = new AtomicLong(1L);
    private static final AtomicLong nextGlobalPendingReleasesId = new AtomicLong(1L);

    private static final Comparator<Member> AGE_ORDERING = (a, b) -> {
        if (a.uniqueAddress().equals(b.uniqueAddress())) return 0;
        if (a.isOlderThan(b)) return -1;
        if (b.isOlderThan(a)) return 1;
        return a.uniqueAddress().compareTo(b.uniqueAddress());
    };

    private final Props singletonProps;
    private final Object terminationMessage;
    private final ClusterSingletonManagerSettings settings;
    private final Cluster cluster;
    private final Duration removalMargin;
    private final int maxHandOverRetries;
    private final int maxTakeOverRetries;
    private final NavigableSet<Member> membersByAge = new TreeSet<>(AGE_ORDERING);
    private final Lease lease;
    private final LeaseUsageSettings leaseUsageSettings;
    private final Set<ActorRef> handOverTo = new HashSet<>();

    private State state = State.START;
    private ActorRef singleton;
    private boolean selfUp = false;
    private boolean selfExited = false;
    private boolean restarting = false;
    private Member previousOldest;
    private Member newOldest;
    private Cancellable retryTask;
    private Cancellable leaseRetryTask;
    private boolean leaseRequestInProgress = false;
    private boolean waitingForLeaseReleases = false;
    private boolean holdingLease = false;
    private long leaseAcquireAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
    private long leaseLostAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
    private long activePendingReleasesId = 0L;
    private CompletionStage<Boolean> leaseAcquireInProgress;
    private final Cancellable exitingShutdownTask;

    /**
     * 创建 {@link ClusterSingletonManager} 的 {@link Props}。
     */
    public static Props props(
            Props singletonProps,
            Object terminationMessage,
            ClusterSingletonManagerSettings settings) {
        return Props.create(ClusterSingletonManager.class,
                        () -> new ClusterSingletonManager(singletonProps, terminationMessage, settings))
                .withDispatcher(Dispatchers.InternalDispatcherId)
                .withDeploy(Deploy.local);
    }

    private ClusterSingletonManager(
            Props singletonProps,
            Object terminationMessage,
            ClusterSingletonManagerSettings settings) {
        this.singletonProps = singletonProps;
        this.terminationMessage = terminationMessage;
        this.settings = settings;
        this.cluster = Cluster.get(getContext().system());
        if (settings.role().isPresent() && !cluster.selfRoles().contains(settings.role().get())) {
            throw new IllegalArgumentException(
                    "This cluster member [" + cluster.selfAddress() + "] doesn't have the role ["
                            + settings.role().get() + "]");
        }
        Duration configuredMargin = settings.removalMargin();
        this.removalMargin = (configuredMargin == null || configuredMargin.isZero())
                ? cluster.downingProvider().downRemovalMargin()
                : configuredMargin;
        int minRetries = getContext().system().settings().config()
                .getInt("tapio.cluster.singleton.min-number-of-hand-over-retries");
        if (minRetries < 1) {
            throw new IllegalArgumentException("min-number-of-hand-over-retries must be >= 1");
        }
        long ratio = settings.handOverRetryInterval().toMillis() > 0
                ? removalMargin.toMillis() / settings.handOverRetryInterval().toMillis()
                : 0L;
        this.maxHandOverRetries = Math.max(minRetries, (int) ratio + 3);
        this.maxTakeOverRetries = Math.max(1, this.maxHandOverRetries - 3);

        if (settings.leaseUsageSettings().isPresent()) {
            this.leaseUsageSettings = settings.leaseUsageSettings().get();
            String leaseName = leaseUsageSettings.getLeaseName().isEmpty()
                    ? getContext().system().settings().name() + "-singleton-" + getSelf().path().toStringWithoutAddress()
                    : leaseUsageSettings.getLeaseName();
            this.lease = LeaseProvider.get(getContext().system())
                    .getLease(leaseName, leaseUsageSettings.leaseImplementation(),
                            cluster.selfUniqueAddress().address().hostPort());
        } else {
            this.leaseUsageSettings = null;
            this.lease = null;
        }
        ActorRef self = getSelf();
        this.exitingShutdownTask = CoordinatedShutdown.get(getContext().system()).addCancellableTask(
                CoordinatedShutdown.PhaseClusterExiting,
                "singleton-exiting-" + getSelf().path().name(),
                () -> {
                    self.tell(SelfExiting.INSTANCE, ActorRef.noSender);
                    return CompletableFuture.completedFuture(Done.done());
                });
    }

    private Object terminationMessage(boolean leaseLost) {
        if (terminationMessage instanceof Internal.TerminationMessages tm) {
            return leaseLost ? tm.leaseLost() : tm.normal();
        }
        return terminationMessage;
    }

    @Override
    public void preStart() {
        cluster.subscribe(getSelf(), ClusterEvent.SubscriptionInitialStateMode.InitialStateAsSnapshot,
                ClusterEvent.MemberEvent.class);
    }

    @Override
    public void preRestart(Throwable reason, Optional<Object> message) throws Exception {
        restarting = true;
        super.preRestart(reason, message);
    }

    @Override
    public void postStop() throws Exception {
        super.postStop();
        exitingShutdownTask.cancel();
        cancelRetry();
        cancelLeaseRetry();
        cluster.unsubscribe(getSelf());
        if (lease != null && !restarting) {
            if (holdingLease) {
                releaseLease();
            } else if (leaseAcquireInProgress != null) {
                releaseLeaseIfAcquired();
            }
        }
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ClusterEvent.CurrentClusterState.class, this::onSnapshot)
                .match(ClusterEvent.MemberUp.class, e -> addMember(e.member()))
                .match(ClusterEvent.MemberExited.class, e -> {
                    if (e.member().uniqueAddress().equals(cluster.selfUniqueAddress())) {
                        selfExited = true;
                        if (state == State.WAS_OLDEST || state == State.YOUNGER) {
                            transitionTo(State.END);
                        }
                    }
                    removeMember(e.member());
                })
                .match(ClusterEvent.MemberDowned.class, e -> {
                    if (e.member().uniqueAddress().equals(cluster.selfUniqueAddress())) {
                        onSelfDowned();
                    }
                })
                .match(ClusterEvent.MemberRemoved.class, e -> onMemberRemoved(e.member()))
                .match(DelayedMemberRemoved.class, d -> onDelayedMemberRemoved(d.member()))
                .match(SelfExiting.class, ignored -> onSelfExiting())
                .match(HandOverToMe.class, ignored -> onHandOverToMe(getSender()))
                .match(HandOverInProgress.class, ignored -> cancelRetry())
                .match(HandOverDone.class, ignored -> onHandOverDone(getSender()))
                .match(TakeOverFromMe.class, ignored -> onTakeOverFromMe(getSender()))
                .match(HandOverRetry.class, r -> onHandOverRetry(r.count()))
                .match(TakeOverRetry.class, r -> onTakeOverRetry(r.count()))
                .match(AcquireLeaseCompleted.class, this::onAcquireLeaseCompleted)
                .match(LeaseRetry.class, ignored -> onLeaseRetry())
                .match(PendingLeaseReleasesCompleted.class, this::onPendingLeaseReleasesCompleted)
                .match(AcquiredLeaseLost.class, this::onLeaseLost)
                .match(Terminated.class, this::onTerminated)
                .build();
    }

    private boolean matchesRole(Member m) {
        return settings.role().map(m::hasRole).orElse(true);
    }

    private void onSnapshot(ClusterEvent.CurrentClusterState snapshot) {
        membersByAge.clear();
        for (Member m : snapshot.members()) {
            if (matchesRole(m) && m.dataCenter().equals(cluster.selfDataCenter())
                    && (m.status() == MemberStatus.Up || m.status() == MemberStatus.Leaving)) {
                membersByAge.add(m);
                if (m.uniqueAddress().equals(cluster.selfUniqueAddress())) {
                    selfUp = true;
                    if (state == State.START) {
                        state = State.YOUNGER;
                    }
                }
            }
        }
        evaluateOldest();
    }

    private void addMember(Member m) {
        if (!matchesRole(m) || !m.dataCenter().equals(cluster.selfDataCenter())) {
            return;
        }
        if (m.uniqueAddress().equals(cluster.selfUniqueAddress())) {
            selfUp = true;
            if (state == State.START) {
                state = State.YOUNGER;
            }
        }
        membersByAge.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
        membersByAge.add(m);
        evaluateOldest();
    }

    private void removeMember(Member m) {
        if (!matchesRole(m) || !m.dataCenter().equals(cluster.selfDataCenter())) {
            return;
        }
        membersByAge.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
        evaluateOldest();
    }

    private void onSelfExiting() {
        selfExited = true;
        if (state == State.OLDEST || state == State.ACQUIRING_LEASE) {
            if (membersByAge.size() <= 1) {
                stopSingletonForExit();
            }
        } else if (state == State.WAS_OLDEST || state == State.YOUNGER) {
            transitionTo(State.END);
        }
    }

    private void onSelfDowned() {
        if (singleton != null) {
            transitionTo(State.STOPPING);
            singleton.tell(terminationMessage(false), getSelf());
        } else {
            transitionTo(State.END);
            getContext().stop(getSelf());
        }
    }

    private void stopSingletonForExit() {
        if (singleton != null) {
            transitionTo(State.STOPPING);
            singleton.tell(terminationMessage(false), getSelf());
        } else {
            transitionTo(State.END);
        }
    }

    private void onMemberRemoved(Member m) {
        if (m.uniqueAddress().equals(cluster.selfUniqueAddress())) {
            onSelfDowned();
            return;
        }
        if (!matchesRole(m) || !m.dataCenter().equals(cluster.selfDataCenter())) {
            return;
        }
        membersByAge.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
        scheduleDelayedMemberRemoved(m);
        evaluateOldest();
    }

    private void scheduleDelayedMemberRemoved(Member m) {
        if (!removalMargin.isZero() && !removalMargin.isNegative()) {
            log().debug("Schedule DelayedMemberRemoved for [{}]", m.address());
            getContext().system().scheduler().scheduleOnce(
                    removalMargin, getSelf(), new DelayedMemberRemoved(m),
                    getContext().dispatcher(), getSelf());
        } else {
            getSelf().tell(new DelayedMemberRemoved(m), getSelf());
        }
    }

    private void onDelayedMemberRemoved(Member m) {
        if (selfExited) {
            return;
        }
        if (state == State.BECOMING_OLDEST && previousOldest != null
                && previousOldest.uniqueAddress().equals(m.uniqueAddress())) {
            cancelRetry();
            previousOldest = null;
            tryStartOldest();
        } else if (state == State.WAS_OLDEST && newOldest != null
                && newOldest.uniqueAddress().equals(m.uniqueAddress())) {
            cancelRetry();
            transitionTo(State.END);
        }
    }

    private void evaluateOldest() {
        if (!selfUp || membersByAge.isEmpty() || state == State.END || state == State.STOPPING) {
            return;
        }
        Member currentOldest = membersByAge.first();
        boolean selfIsOldest = currentOldest.uniqueAddress().equals(cluster.selfUniqueAddress());

        switch (state) {
            case START, YOUNGER -> {
                if (selfIsOldest && !selfExited) {
                    if (previousOldest == null || previousOldest.uniqueAddress().equals(cluster.selfUniqueAddress())) {
                        tryStartOldest();
                    } else {
                        state = State.BECOMING_OLDEST;
                        sendHandOverToMe();
                        scheduleHandOverRetry(1);
                    }
                } else {
                    previousOldest = currentOldest;
                }
            }
            case OLDEST -> {
                if (!selfIsOldest) {
                    newOldest = currentOldest;
                    transitionTo(State.WAS_OLDEST);
                    sendTakeOverFromMe();
                    scheduleTakeOverRetry(1);
                }
            }
            case BECOMING_OLDEST -> {
                if (!selfIsOldest) {
                    cancelRetry();
                    previousOldest = currentOldest;
                    transitionTo(State.YOUNGER);
                }
            }
            case ACQUIRING_LEASE -> {
                if (!selfIsOldest) {
                    newOldest = currentOldest;
                    transitionTo(State.WAS_OLDEST);
                    if (singleton != null) {
                        sendTakeOverFromMe();
                        scheduleTakeOverRetry(1);
                    } else {
                        previousOldest = currentOldest;
                        transitionTo(State.YOUNGER);
                    }
                }
            }
            case WAS_OLDEST -> newOldest = currentOldest;
            case HANDING_OVER, STOPPING, END -> { }
        }
    }

    private void transitionTo(State next) {
        State prev = this.state;
        if (prev == next) {
            return;
        }
        if (prev == State.ACQUIRING_LEASE && next != State.ACQUIRING_LEASE) {
            cancelLeaseRetry();
            waitingForLeaseReleases = false;
            activePendingReleasesId = 0L;
            if (next != State.OLDEST && leaseRequestInProgress) {
                log().info("Releasing lease once acquire in progress completed as leaving AcquiringLease going to [{}]",
                        next);
                releaseLeaseIfAcquired();
            }
        }
        if (prev == State.OLDEST && next != State.OLDEST && lease != null) {
            log().info("Releasing lease as leaving Oldest");
            releaseLease();
        }
        this.state = next;
    }

    private void onHandOverToMe(ActorRef sender) {
        switch (state) {
            case OLDEST, WAS_OLDEST, ACQUIRING_LEASE -> {
                cancelRetry();
                handOverTo.add(sender);
                sender.tell(HandOverInProgress.INSTANCE, getSelf());
                transitionTo(State.HANDING_OVER);
                if (singleton != null) {
                    log().info("Stopping singleton actor [{}] for hand-over to [{}]",
                            singleton.path(), sender.path().address());
                    singleton.tell(terminationMessage(false), getSelf());
                } else {
                    finishHandOver();
                }
            }
            case HANDING_OVER -> {
                handOverTo.add(sender);
                sender.tell(HandOverInProgress.INSTANCE, getSelf());
            }
            case YOUNGER -> {
                Member selfMember = cluster.selfMember();
                if (selfMember.status() != MemberStatus.Leaving && selfMember.status() != MemberStatus.Exiting) {
                    sender.tell(HandOverDone.INSTANCE, getSelf());
                }
            }
            default -> { }
        }
    }

    private void onHandOverDone(ActorRef sender) {
        if (state == State.BECOMING_OLDEST) {
            if (previousOldest != null && !isSameNode(sender, previousOldest)) {
                return;
            }
            cancelRetry();
            previousOldest = null;
            tryStartOldest();
        }
    }

    private void onTakeOverFromMe(ActorRef sender) {
        if (state == State.BECOMING_OLDEST) {
            if (previousOldest == null || isSameNode(sender, previousOldest)) {
                sender.tell(HandOverToMe.INSTANCE, getSelf());
            }
        } else if (state == State.OLDEST || state == State.ACQUIRING_LEASE) {
            sender.tell(HandOverToMe.INSTANCE, getSelf());
        }
    }

    private boolean isSameNode(ActorRef ref, Member member) {
        Address senderAddr = ref.path().address();
        Address expectedAddr = member.address();
        return senderAddr.equals(expectedAddr)
                || (senderAddr.host() == null && expectedAddr.equals(cluster.selfAddress()));
    }

    private void onTerminated(Terminated t) {
        if (!t.actor().equals(singleton)) {
            return;
        }
        log().info("Singleton actor [{}] was terminated", singleton.path());
        singleton = null;
        if (state == State.HANDING_OVER) {
            finishHandOver();
        } else if (state == State.STOPPING) {
            transitionTo(State.END);
            if (cluster.selfMember().status() == MemberStatus.Down) {
                getContext().stop(getSelf());
            }
        } else if (state == State.ACQUIRING_LEASE) {
            if (leaseLostAttempt != NO_LEASE_ACQUIRE_ATTEMPT) {
                leaseLostAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
                tryAcquireLease();
            } else if (!leaseRequestInProgress) {
                tryAcquireLease();
            }
        }
    }

    private void finishHandOver() {
        boolean hadTargets = !handOverTo.isEmpty();
        for (ActorRef peer : handOverTo) {
            peer.tell(HandOverDone.INSTANCE, getSelf());
        }
        handOverTo.clear();
        transitionTo((selfExited || hadTargets) ? State.END : State.YOUNGER);
    }

    private void tryStartOldest() {
        if (singleton != null || state == State.END || state == State.STOPPING) {
            return;
        }
        if (lease != null && !holdingLease) {
            transitionTo(State.ACQUIRING_LEASE);
            tryAcquireLease();
            return;
        }
        transitionTo(State.OLDEST);
        log().info("Singleton manager starting singleton actor [{}]",
                getSelf().path().child(settings.singletonName()));
        singleton = getContext().actorOf(singletonProps, settings.singletonName());
        getContext().watch(singleton);
    }

    private void tryAcquireLease() {
        if (lease == null || state != State.ACQUIRING_LEASE || leaseRequestInProgress) {
            return;
        }
        CompletableFuture<Done> releasesCompleted = PendingLeaseReleases.INSTANCE.get(getContext().system()).completed(lease);
        if (!releasesCompleted.isDone()) {
            if (!waitingForLeaseReleases) {
                waitingForLeaseReleases = true;
                leaseRequestInProgress = true;
                long id = nextGlobalPendingReleasesId.getAndIncrement();
                activePendingReleasesId = id;
                ActorRef self = getSelf();
                releasesCompleted.whenComplete(
                        (ignored, err) -> self.tell(new PendingLeaseReleasesCompleted(id), ActorRef.noSender));
            }
            return;
        }
        long attempt = nextGlobalLeaseAcquireAttempt.getAndIncrement();
        leaseAcquireAttempt = attempt;
        leaseRequestInProgress = true;
        ActorRef self = getSelf();
        CompletionStage<Boolean> acquireFuture = lease.acquire(
                reason -> self.tell(new AcquiredLeaseLost(attempt, reason), ActorRef.noSender));
        this.leaseAcquireInProgress = acquireFuture;
        acquireFuture.whenComplete((acquired, err) -> {
            boolean ok = err == null && Boolean.TRUE.equals(acquired);
            self.tell(new AcquireLeaseCompleted(attempt, ok, err), ActorRef.noSender);
        });
    }

    private void onPendingLeaseReleasesCompleted(PendingLeaseReleasesCompleted msg) {
        if (activePendingReleasesId != msg.id()) {
            return;
        }
        activePendingReleasesId = 0L;
        waitingForLeaseReleases = false;
        leaseRequestInProgress = false;
        if (state == State.ACQUIRING_LEASE && singleton == null) {
            tryAcquireLease();
        }
    }

    private void onAcquireLeaseCompleted(AcquireLeaseCompleted result) {
        if (state != State.ACQUIRING_LEASE || result.attempt() != leaseAcquireAttempt) {
            log().debug("Ignoring result [{}] of abandoned lease acquire in [{}]", result.acquired(), state);
            return;
        }
        leaseRequestInProgress = false;
        leaseAcquireInProgress = null;
        if (result.failure() != null) {
            log().warning("Failed to acquire singleton lease [{}]: {}",
                    lease.getSettings().leaseName(), result.failure().getMessage());
        }
        if (result.acquired()) {
            holdingLease = true;
            tryStartOldest();
        } else {
            leaseAcquireAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
            scheduleLeaseRetry();
        }
    }

    private void onLeaseRetry() {
        leaseRetryTask = null;
        if (state == State.ACQUIRING_LEASE && !leaseRequestInProgress && singleton == null) {
            tryAcquireLease();
        } else {
            log().debug("Ignoring lease retry, as lease acquire is in progress or old singleton has not terminated");
        }
    }

    private void onLeaseLost(AcquiredLeaseLost lost) {
        if (state != State.OLDEST || lost.attempt() != leaseAcquireAttempt) {
            log().debug("Ignoring loss of lease of earlier acquire [{}] in [{}]", lost.attempt(), state);
            return;
        }
        log().warning("Lease has been lost. Reason: {}. Terminating singleton and trying to re-acquire lease",
                lost.reason().map(Throwable::getMessage).orElse("unknown"));
        if (singleton != null) {
            leaseLostAttempt = lost.attempt();
            singleton.tell(terminationMessage(true), getSelf());
            transitionTo(State.ACQUIRING_LEASE);
        } else {
            transitionTo(State.ACQUIRING_LEASE);
            getSelf().tell(LeaseRetry.INSTANCE, getSelf());
        }
    }

    private void releaseLease() {
        holdingLease = false;
        leaseAcquireInProgress = null;
        leaseAcquireAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
        CompletionStage<Done> done = lease.release().handle((released, err) -> {
            if (err != null) {
                log().warning("Failed to release singleton lease [{}]: {}",
                        lease.getSettings().leaseName(), err.getMessage());
            }
            return Done.done();
        });
        PendingLeaseReleases.INSTANCE.get(getContext().system()).register(lease, done);
    }

    private void releaseLeaseIfAcquired() {
        CompletionStage<Boolean> inProgress = this.leaseAcquireInProgress;
        this.leaseAcquireInProgress = null;
        this.leaseRequestInProgress = false;
        this.leaseAcquireAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
        if (inProgress != null) {
            CompletionStage<Done> done = inProgress.thenCompose(acquired ->
                    Boolean.TRUE.equals(acquired)
                            ? lease.release()
                            : CompletableFuture.completedFuture(Boolean.FALSE))
                    .handle((released, err) -> {
                        if (err != null) {
                            log().warning("Failed to release singleton lease [{}]: {}",
                                    lease.getSettings().leaseName(), err.getMessage());
                        }
                        return Done.done();
                    });
            PendingLeaseReleases.INSTANCE.get(getContext().system()).register(lease, done);
        }
    }

    private void scheduleLeaseRetry() {
        cancelLeaseRetry();
        leaseRetryTask = getContext().system().scheduler().scheduleOnce(
                leaseUsageSettings.getLeaseRetryInterval(),
                getSelf(),
                LeaseRetry.INSTANCE,
                getContext().dispatcher(),
                getSelf());
    }

    private void cancelLeaseRetry() {
        if (leaseRetryTask != null) {
            leaseRetryTask.cancel();
            leaseRetryTask = null;
        }
    }

    private void sendHandOverToMe() {
        if (previousOldest != null) {
            peerSelection(previousOldest.address()).tell(HandOverToMe.INSTANCE, getSelf());
        }
    }

    private void sendTakeOverFromMe() {
        if (newOldest != null) {
            peerSelection(newOldest.address()).tell(TakeOverFromMe.INSTANCE, getSelf());
        }
    }

    private void onHandOverRetry(int count) {
        if (state != State.BECOMING_OLDEST) {
            return;
        }
        if (count <= maxHandOverRetries) {
            sendHandOverToMe();
            scheduleHandOverRetry(count + 1);
        } else {
            throw new ClusterSingletonManagerIsStuck(
                    "Becoming singleton oldest was stuck because previous oldest [" + previousOldest
                            + "] is unresponsive");
        }
    }

    private void onTakeOverRetry(int count) {
        if (state != State.WAS_OLDEST) {
            return;
        }
        if ((cluster.isTerminated() || selfExited) && (newOldest == null || count > maxTakeOverRetries)) {
            stopSingletonForExit();
        } else if (count <= maxTakeOverRetries) {
            sendTakeOverFromMe();
            scheduleTakeOverRetry(count + 1);
        } else {
            throw new ClusterSingletonManagerIsStuck(
                    "Expected hand-over to [" + newOldest + "] never occurred");
        }
    }

    private ActorSelection peerSelection(Address address) {
        return getContext().actorSelection(address + getSelf().path().toStringWithoutAddress());
    }

    private void scheduleHandOverRetry(int nextCount) {
        cancelRetry();
        retryTask = getContext().getSystem().scheduler().scheduleOnce(
                settings.handOverRetryInterval(),
                getSelf(),
                new HandOverRetry(nextCount),
                getContext().getDispatcher(),
                getSelf());
    }

    private void scheduleTakeOverRetry(int nextCount) {
        cancelRetry();
        retryTask = getContext().getSystem().scheduler().scheduleOnce(
                settings.handOverRetryInterval(),
                getSelf(),
                new TakeOverRetry(nextCount),
                getContext().getDispatcher(),
                getSelf());
    }

    private void cancelRetry() {
        if (retryTask != null) {
            retryTask.cancel();
            retryTask = null;
        }
    }
}
