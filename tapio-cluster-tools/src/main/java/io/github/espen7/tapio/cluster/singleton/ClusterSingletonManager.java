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

import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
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
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;

import java.util.Comparator;
import java.util.HashSet;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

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

    private enum State {
        START,
        YOUNGER,
        BECOMING_OLDEST,
        ACQUIRING_LEASE,
        OLDEST,
        WAS_OLDEST,
        HANDING_OVER,
        END
    }

    private enum HandOverRetryTick {
        INSTANCE
    }

    private enum TakeOverRetryTick {
        INSTANCE
    }

    private record AcquireLeaseCompleted(long attempt, boolean acquired, Throwable failure) {
    }

    private enum LeaseRetry {
        INSTANCE
    }

    private record AcquiredLeaseLost(long attempt, Optional<Throwable> reason) {
    }

    private record PendingLeaseReleasesCompleted(long id) {
    }

    private record LeaseReleaseFinished(CompletionStage<Boolean> stage, Throwable error) {
    }

    private static final long NO_LEASE_ACQUIRE_ATTEMPT = 0L;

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
    private final NavigableSet<Member> oldestChangedBuffer = new TreeSet<>(AGE_ORDERING);
    private final Lease lease;
    private final LeaseUsageSettings leaseUsageSettings;
    private final Set<ActorRef> handOverTo = new HashSet<>();
    private final Set<CompletionStage<Boolean>> pendingLeaseReleases = new HashSet<>();

    private State state = State.START;
    private ActorRef singleton;
    private boolean selfUp = false;
    private boolean selfExited = false;
    private Member previousOldest;
    private Member newOldest;
    private Cancellable retryTask;
    private Cancellable leaseRetryTask;
    private boolean leaseRequestInProgress = false;
    private boolean waitingForLeaseReleases = false;
    private boolean holdingLease = false;
    private long leaseAcquireAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
    private long nextLeaseAcquireAttempt = 1L;
    private long nextPendingReleasesId = 1L;
    private long activePendingReleasesId = 0L;
    private CompletionStage<Boolean> leaseAcquireInProgress;

    /**
     * 创建 {@link ClusterSingletonManager} 的 {@link Props}。
     */
    public static Props props(
            Props singletonProps,
            Object terminationMessage,
            ClusterSingletonManagerSettings settings) {
        return Props.create(ClusterSingletonManager.class,
                () -> new ClusterSingletonManager(singletonProps, terminationMessage, settings));
    }

    private ClusterSingletonManager(
            Props singletonProps,
            Object terminationMessage,
            ClusterSingletonManagerSettings settings) {
        this.singletonProps = singletonProps;
        this.terminationMessage = terminationMessage;
        this.settings = settings;
        this.cluster = Cluster.get(getContext().system());
        if (settings.leaseUsageSettings().isPresent()) {
            this.leaseUsageSettings = settings.leaseUsageSettings().get();
            String leaseName = leaseUsageSettings.getLeaseName().isEmpty()
                    ? getContext().system().settings().name() + "-singleton-" + getSelf().path().toStringWithoutAddress()
                    : leaseUsageSettings.getLeaseName();
            this.lease = LeaseProvider.get(getContext().system())
                    .getLease(leaseName, leaseUsageSettings.leaseImplementation(), cluster.selfAddress().toString());
        } else {
            this.leaseUsageSettings = null;
            this.lease = null;
        }
    }

    @Override
    public void preStart() {
        cluster.subscribe(getSelf(), ClusterEvent.SubscriptionInitialStateMode.InitialStateAsEvents,
                ClusterEvent.MemberEvent.class);
    }

    @Override
    public void postStop() throws Exception {
        super.postStop();
        cancelRetry();
        cancelLeaseRetry();
        cluster.unsubscribe(getSelf());
        if (lease != null && (holdingLease || leaseAcquireInProgress != null)) {
            releaseLease();
        }
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ClusterEvent.MemberUp.class, e -> addMember(e.member()))
                .match(ClusterEvent.MemberLeft.class, e -> removeOrUpdateMember(e.member()))
                .match(ClusterEvent.MemberExited.class, e -> {
                    if (e.member().uniqueAddress().equals(cluster.selfUniqueAddress())) {
                        selfExited = true;
                    }
                    removeOrUpdateMember(e.member());
                })
                .match(ClusterEvent.MemberDowned.class, e -> removeOrUpdateMember(e.member()))
                .match(ClusterEvent.MemberRemoved.class, e -> onMemberRemoved(e.member()))
                .match(HandOverToMe.class, ignored -> onHandOverToMe(getSender()))
                .match(HandOverInProgress.class, ignored -> cancelRetry())
                .match(HandOverDone.class, ignored -> onHandOverDone(getSender()))
                .match(TakeOverFromMe.class, ignored -> onTakeOverFromMe(getSender()))
                .match(HandOverRetryTick.class, ignored -> sendHandOverToMe())
                .match(TakeOverRetryTick.class, ignored -> sendTakeOverFromMe())
                .match(AcquireLeaseCompleted.class, this::onAcquireLeaseCompleted)
                .match(LeaseRetry.class, ignored -> onLeaseRetry())
                .match(PendingLeaseReleasesCompleted.class, this::onPendingLeaseReleasesCompleted)
                .match(LeaseReleaseFinished.class, this::onLeaseReleaseFinished)
                .match(AcquiredLeaseLost.class, this::onLeaseLost)
                .match(Terminated.class, this::onTerminated)
                .build();
    }

    private boolean matchesRole(Member m) {
        return settings.role().map(m::hasRole).orElse(true);
    }

    private void addMember(Member m) {
        if (!matchesRole(m)) {
            return;
        }
        if (m.uniqueAddress().equals(cluster.selfUniqueAddress())) {
            selfUp = true;
            if (state == State.START) {
                state = State.YOUNGER;
            }
        }
        oldestChangedBuffer.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
        oldestChangedBuffer.add(m);
        evaluateOldest();
    }

    private void removeOrUpdateMember(Member m) {
        if (!matchesRole(m)) {
            return;
        }
        oldestChangedBuffer.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
        if (m.status() == MemberStatus.Up) {
            oldestChangedBuffer.add(m);
        }
        evaluateOldest();
    }

    private void onMemberRemoved(Member m) {
        if (m.uniqueAddress().equals(cluster.selfUniqueAddress())) {
            getContext().stop(getSelf());
            return;
        }
        if (!matchesRole(m)) {
            return;
        }
        oldestChangedBuffer.removeIf(existing -> existing.uniqueAddress().equals(m.uniqueAddress()));
        if (state == State.BECOMING_OLDEST && previousOldest != null
                && previousOldest.uniqueAddress().equals(m.uniqueAddress())) {
            cancelRetry();
            previousOldest = null;
            tryStartOldest();
            return;
        }
        evaluateOldest();
    }

    private void evaluateOldest() {
        if (!selfUp || oldestChangedBuffer.isEmpty() || state == State.END) {
            return;
        }
        Member currentOldest = oldestChangedBuffer.first();
        boolean selfIsOldest = currentOldest.uniqueAddress().equals(cluster.selfUniqueAddress());

        switch (state) {
            case START, YOUNGER -> {
                if (selfIsOldest && !selfExited) {
                    if (previousOldest == null || previousOldest.uniqueAddress().equals(cluster.selfUniqueAddress())) {
                        tryStartOldest();
                    } else {
                        state = State.BECOMING_OLDEST;
                        sendHandOverToMe();
                        scheduleHandOverRetry();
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
                    scheduleTakeOverRetry();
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
                    if (singleton != null) {
                        newOldest = currentOldest;
                        transitionTo(State.WAS_OLDEST);
                        sendTakeOverFromMe();
                        scheduleTakeOverRetry();
                    } else {
                        previousOldest = currentOldest;
                        transitionTo(State.YOUNGER);
                    }
                }
            }
            case WAS_OLDEST -> newOldest = currentOldest;
            case HANDING_OVER, END -> { }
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
        if (prev == State.OLDEST && next != State.OLDEST && lease != null && holdingLease) {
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
                    singleton.tell(terminationMessage, getSelf());
                } else {
                    finishHandOver();
                }
            }
            case HANDING_OVER -> {
                handOverTo.add(sender);
                sender.tell(HandOverInProgress.INSTANCE, getSelf());
            }
            case YOUNGER -> sender.tell(HandOverDone.INSTANCE, getSelf());
            default -> { }
        }
    }

    private void onHandOverDone(ActorRef sender) {
        if (state == State.BECOMING_OLDEST) {
            if (previousOldest != null) {
                Address senderAddr = sender.path().address();
                Address expectedAddr = previousOldest.address();
                boolean sameNode = senderAddr.equals(expectedAddr)
                        || (senderAddr.host() == null && expectedAddr.equals(cluster.selfAddress()));
                if (!sameNode) {
                    return;
                }
            }
            cancelRetry();
            previousOldest = null;
            tryStartOldest();
        }
    }

    private void onTakeOverFromMe(ActorRef sender) {
        if (state == State.BECOMING_OLDEST || state == State.YOUNGER) {
            sender.tell(HandOverToMe.INSTANCE, getSelf());
        }
    }

    private void onTerminated(Terminated t) {
        if (!t.actor().equals(singleton)) {
            return;
        }
        log().info("Singleton actor [{}] was terminated", singleton.path());
        singleton = null;
        if (lease != null && holdingLease) {
            releaseLease();
        }
        if (state == State.HANDING_OVER) {
            finishHandOver();
        } else if (state == State.ACQUIRING_LEASE && !leaseRequestInProgress) {
            tryAcquireLease();
        }
    }

    private void finishHandOver() {
        for (ActorRef peer : handOverTo) {
            peer.tell(HandOverDone.INSTANCE, getSelf());
        }
        handOverTo.clear();
        transitionTo(selfExited ? State.END : State.YOUNGER);
    }

    private void tryStartOldest() {
        if (singleton != null || state == State.END) {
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
        if (!pendingLeaseReleases.isEmpty()) {
            if (!waitingForLeaseReleases) {
                waitingForLeaseReleases = true;
                leaseRequestInProgress = true;
                long id = nextPendingReleasesId++;
                activePendingReleasesId = id;
                ActorRef self = getSelf();
                CompletableFuture<?>[] all = pendingLeaseReleases.stream()
                        .map(stage -> stage.toCompletableFuture().exceptionally(ignored -> Boolean.FALSE))
                        .toArray(CompletableFuture[]::new);
                CompletableFuture.allOf(all).whenComplete(
                        (ignored, err) -> self.tell(new PendingLeaseReleasesCompleted(id), ActorRef.noSender));
            }
            return;
        }
        long attempt = nextLeaseAcquireAttempt++;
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
        holdingLease = false;
        if (singleton != null) {
            singleton.tell(terminationMessage, getSelf());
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
        trackRelease(lease.release());
    }

    private void releaseLeaseIfAcquired() {
        CompletionStage<Boolean> inProgress = this.leaseAcquireInProgress;
        this.leaseAcquireInProgress = null;
        this.leaseRequestInProgress = false;
        this.leaseAcquireAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
        if (inProgress != null) {
            CompletionStage<Boolean> releaseStage = inProgress.thenCompose(acquired ->
                    Boolean.TRUE.equals(acquired)
                            ? lease.release()
                            : CompletableFuture.completedFuture(Boolean.FALSE));
            trackRelease(releaseStage);
        }
    }

    private void trackRelease(CompletionStage<Boolean> releaseStage) {
        pendingLeaseReleases.add(releaseStage);
        ActorRef self = getSelf();
        releaseStage.whenComplete((ignored, err) ->
                self.tell(new LeaseReleaseFinished(releaseStage, err), ActorRef.noSender));
    }

    private void onLeaseReleaseFinished(LeaseReleaseFinished finished) {
        if (finished.error() != null) {
            log().warning("Failed to release singleton lease [{}]: {}",
                    lease.getSettings().leaseName(), finished.error().getMessage());
        }
        pendingLeaseReleases.remove(finished.stage());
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

    private ActorSelection peerSelection(Address address) {
        return getContext().actorSelection(address + getSelf().path().toStringWithoutAddress());
    }

    private void scheduleHandOverRetry() {
        cancelRetry();
        retryTask = getContext().getSystem().scheduler().scheduleWithFixedDelay(
                settings.handOverRetryInterval(),
                settings.handOverRetryInterval(),
                getSelf(),
                HandOverRetryTick.INSTANCE,
                getContext().getDispatcher(),
                getSelf());
    }

    private void scheduleTakeOverRetry() {
        cancelRetry();
        retryTask = getContext().getSystem().scheduler().scheduleWithFixedDelay(
                settings.handOverRetryInterval(),
                settings.handOverRetryInterval(),
                getSelf(),
                TakeOverRetryTick.INSTANCE,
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
