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
package io.github.espen7.tapio.cluster.sbr;

import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.AbstractActorWithStash;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Cancellable;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.MemberStatus;
import io.github.espen7.tapio.cluster.UniqueAddress;
import io.github.espen7.tapio.coordination.lease.Lease;
import io.github.espen7.tapio.coordination.lease.LeaseProvider;
import io.github.espen7.tapio.remote.ThisActorSystemQuarantinedEvent;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * INTERNAL API：脑裂解决器 Actor，委托 {@link DowningStrategy} 执行稳定窗口后的脑裂裁决。
 */
@InternalApi
public final class SplitBrainResolver extends AbstractActorWithStash {

    private enum Tick {
        INSTANCE
    }

    private enum AcquireLease {
        INSTANCE
    }

    private record AcquireLeaseResult(boolean holdingLease) {
    }

    private record ReleaseLeaseResult(boolean released) {
    }

    private sealed interface ReleaseLeaseCondition permits NoLease, WhenMembersRemoved, WhenTimeElapsed {
    }

    private enum NoLease implements ReleaseLeaseCondition {
        INSTANCE
    }

    private record WhenMembersRemoved(Set<UniqueAddress> nodes) implements ReleaseLeaseCondition {
    }

    private record WhenTimeElapsed(long deadlineNanos) implements ReleaseLeaseCondition {
    }

    /**
     * 从系统配置构造 {@link SplitBrainResolver} {@link Props}。
     */
    public static Props props(ActorSystem system) {
        SplitBrainResolverSettings settings = new SplitBrainResolverSettings(system.settings().config());
        return props(settings.downingStableAfter(), settings.createStrategy());
    }

    /**
     * 使用显式稳定时间与策略构造 {@link SplitBrainResolver} {@link Props}。
     */
    public static Props props(Duration stableAfter, DowningStrategy strategy) {
        return Props.create(SplitBrainResolver.class, () -> new SplitBrainResolver(stableAfter, strategy));
    }

    private final Cluster cluster;
    private final String selfDc;
    private final UniqueAddress selfUniqueAddress;
    private final Duration stableAfter;
    private final Duration downAllWhenUnstable;
    private final DowningStrategy strategy;
    private final Lease lease;

    private final Set<Member> members = new HashSet<>();
    private final Set<Member> unreachable = new HashSet<>();
    private Address leader;
    private boolean selfMemberAdded = false;
    private Cancellable tickTimer;
    private long stableDeadlineNanos = 0L;
    private long firstReachabilityChangeNanos = 0L;
    private ReleaseLeaseCondition releaseLeaseCondition = NoLease.INSTANCE;

    public SplitBrainResolver(Duration stableAfter, DowningStrategy strategy) {
        this.cluster = Cluster.get(getContext().getSystem());
        this.selfDc = cluster.selfDataCenter();
        this.selfUniqueAddress = cluster.selfUniqueAddress();
        this.stableAfter = stableAfter;
        SplitBrainResolverSettings settings = new SplitBrainResolverSettings(getContext().getSystem().settings().config());
        this.downAllWhenUnstable = settings.downAllWhenUnstable();
        this.strategy = strategy;
        if (strategy instanceof LeaseMajority lm) {
            String leaseName = lm.safeLeaseName(getContext().getSystem().settings().name());
            this.lease = LeaseProvider.get(getContext().getSystem())
                    .getLease(leaseName, lm.leaseImplementation(), selfUniqueAddress.address().hostPort());
        } else {
            this.lease = null;
        }
    }

    @Override
    public void preStart() {
        cluster.subscribe(getSelf(),
                ClusterEvent.SubscriptionInitialStateMode.InitialStateAsEvents,
                ClusterEvent.ClusterDomainEvent.class);
        getContext().getSystem().eventStream().subscribe(getSelf(), ThisActorSystemQuarantinedEvent.class);
        Duration interval = Duration.ofSeconds(1);
        this.tickTimer = getContext().getSystem().scheduler().scheduleWithFixedDelay(
                interval, interval, getSelf(), Tick.INSTANCE, getContext().getDispatcher(), getSelf());
    }

    @Override
    public void postStop() {
        if (tickTimer != null) {
            tickTimer.cancel();
        }
        getContext().getSystem().eventStream().unsubscribe(getSelf());
        cluster.unsubscribe(getSelf());
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ClusterEvent.MemberUp.class, ev -> onMemberChanged(ev.member(), true))
                .match(ClusterEvent.MemberExited.class, ev -> onMemberChanged(ev.member(), true))
                .match(ClusterEvent.MemberDowned.class, ev -> {
                    Member m = ev.member();
                    if (m.dataCenter().equals(selfDc)) {
                        members.remove(m);
                        members.add(m);
                        if (!m.uniqueAddress().equals(selfUniqueAddress)) {
                            unreachable.add(m);
                        }
                        resetStableDeadline();
                    }
                })
                .match(ClusterEvent.MemberRemoved.class, ev -> {
                    Member m = ev.member();
                    if (m.uniqueAddress().equals(selfUniqueAddress)) {
                        getContext().stop(getSelf());
                        return;
                    }
                    if (m.dataCenter().equals(selfDc)) {
                        members.remove(m);
                        unreachable.remove(m);
                        checkReleaseLeaseWhenRemoved(m.uniqueAddress());
                    }
                })
                .match(ClusterEvent.MemberEvent.class, ev -> onMemberChanged(ev.member(), false))
                .match(ClusterEvent.UnreachableMember.class, ev -> {
                    Member m = ev.member();
                    if (m.dataCenter().equals(selfDc) && !m.uniqueAddress().equals(selfUniqueAddress)) {
                        unreachable.add(m);
                        noteReachabilityChange();
                        resetStableDeadline();
                    }
                })
                .match(ClusterEvent.ReachableMember.class, ev -> {
                    Member m = ev.member();
                    if (m.dataCenter().equals(selfDc) && !m.uniqueAddress().equals(selfUniqueAddress)) {
                        unreachable.remove(m);
                        noteReachabilityChange();
                        resetStableDeadline();
                        if (unreachable.isEmpty()) {
                            firstReachabilityChangeNanos = 0L;
                        }
                    }
                })
                .match(ClusterEvent.LeaderChanged.class, ev -> leader = ev.leader().orElse(null))
                .match(ThisActorSystemQuarantinedEvent.class, ev -> {
                    if (selfMemberAdded) {
                        log().warning("SBR downing self [{}] because it was quarantined by [{}]",
                                selfUniqueAddress.address(), ev.remoteAddress());
                        cluster.down(selfUniqueAddress.address());
                    }
                })
                .match(Tick.class, tick -> onTick())
                .match(AcquireLease.class, tick -> acquireLeaseNow())
                .match(ReleaseLeaseResult.class, res -> {
                    if (releaseLeaseCondition instanceof WhenTimeElapsed(long deadline)
                            && res.released() && System.nanoTime() - deadline >= 0L) {
                        releaseLeaseCondition = NoLease.INSTANCE;
                    }
                })
                .build();
    }

    private Receive waitingForLease() {
        return receiveBuilder()
                .match(AcquireLeaseResult.class, this::onAcquireLeaseResult)
                .match(ReleaseLeaseResult.class, ignored -> { })
                .match(Tick.class, ignored -> { })
                .matchAny(ignored -> stash())
                .build();
    }

    private void onMemberChanged(Member m, boolean resetTimer) {
        if (!m.dataCenter().equals(selfDc)) {
            return;
        }
        members.remove(m);
        members.add(m);
        if (m.uniqueAddress().equals(selfUniqueAddress) && m.status() == MemberStatus.Up) {
            selfMemberAdded = true;
        }
        if (strategy instanceof StaticQuorum sq) {
            long eligibleCount = members.stream()
                    .filter(mem -> mem.status() != MemberStatus.Down && mem.status() != MemberStatus.Exiting
                            && mem.status() != MemberStatus.Joining && mem.status() != MemberStatus.WeaklyUp)
                    .filter(mem -> sq.role().isEmpty() || mem.hasRole(sq.role().get()))
                    .count();
            if (sq.isTooManyMembers((int) eligibleCount)) {
                log().warning(
                        "The cluster size is [{}] and static-quorum.quorum-size is [{}]. You should not add "
                                + "more than [{}] members to the cluster.",
                        eligibleCount, sq.quorumSize(), sq.quorumSize() * 2 - 1);
            }
        }
        if (resetTimer) {
            resetStableDeadline();
        }
    }

    private void noteReachabilityChange() {
        if (firstReachabilityChangeNanos == 0L) {
            firstReachabilityChangeNanos = System.nanoTime();
        }
    }

    private void resetStableDeadline() {
        if (unreachable.isEmpty()) {
            stableDeadlineNanos = 0L;
        } else {
            stableDeadlineNanos = System.nanoTime() + stableAfter.toNanos();
        }
    }

    private void onTick() {
        checkReleaseLeaseByTime();
        if (!isResponsible() || unreachable.isEmpty()) {
            return;
        }
        long now = System.nanoTime();
        if (!downAllWhenUnstable.isZero() && firstReachabilityChangeNanos != 0L
                && now - firstReachabilityChangeNanos >= stableAfter.plus(downAllWhenUnstable).toNanos()) {
            log().warning("SBR downing all nodes because reachability has been unstable for too long");
            strategy.setSeenBy(cluster.state().seenBy());
            strategy.setReachability(cluster.readView().latestGossip().overview().reachability());
            downMembersSelfLast(members.stream()
                    .filter(m -> m.status() != MemberStatus.Down && m.status() != MemberStatus.Exiting)
                    .toList());
            firstReachabilityChangeNanos = 0L;
            stableDeadlineNanos = 0L;
            return;
        }
        if (stableDeadlineNanos != 0L && now - stableDeadlineNanos >= 0L) {
            stableDeadlineNanos = 0L;
            decide();
        }
    }

    private boolean isResponsible() {
        return selfMemberAdded && leader != null && leader.equals(selfUniqueAddress.address());
    }

    private void decide() {
        if (unreachable.isEmpty() || !isResponsible()) {
            return;
        }
        strategy.setSeenBy(cluster.state().seenBy());
        strategy.setReachability(cluster.readView().latestGossip().overview().reachability());
        if (strategy instanceof LeaseMajority lm) {
            if (lease != null && lease.checkLease()) {
                List<Member> toDown = List.copyOf(unreachable);
                downMembersSelfLast(toDown);
                updateReleaseConditionAfterDowning(toDown, lm);
                return;
            }
            if (lm.isInMinority(members, unreachable) && !lm.acquireLeaseDelayForMinority().isZero()) {
                getContext().system().scheduler().scheduleOnce(
                        lm.acquireLeaseDelayForMinority(),
                        getSelf(),
                        AcquireLease.INSTANCE,
                        getContext().getDispatcher(),
                        getSelf());
            } else {
                acquireLeaseNow();
            }
            return;
        }
        List<Member> toDown = strategy.decideAndSelect(members, unreachable);
        downMembersSelfLast(toDown);
        firstReachabilityChangeNanos = 0L;
    }

    private void downMembersSelfLast(List<Member> toDown) {
        boolean downSelf = false;
        Address selfAddr = selfUniqueAddress.address();
        for (Member m : toDown) {
            if (m.address().equals(selfAddr)) {
                downSelf = true;
            } else {
                log().warning("SBR [{}] downing [{}]", strategy.getClass().getSimpleName(), m.address());
                cluster.down(m.address());
            }
        }
        if (downSelf) {
            log().warning("SBR [{}] downing self [{}]", strategy.getClass().getSimpleName(), selfAddr);
            cluster.down(selfAddr);
        }
    }

    private void acquireLeaseNow() {
        if (lease == null || unreachable.isEmpty()) {
            return;
        }
        getContext().become(waitingForLease());
        ActorRef self = getSelf();
        lease.acquire().whenComplete((acquired, err) -> {
            boolean ok = err == null && Boolean.TRUE.equals(acquired);
            if (err != null) {
                log().warning("SBR [LeaseMajority] failed to acquire lease: {}", err.getMessage());
            }
            self.tell(new AcquireLeaseResult(ok), ActorRef.noSender);
        });
    }

    private void onAcquireLeaseResult(AcquireLeaseResult result) {
        LeaseMajority lm = (LeaseMajority) strategy;
        if (result.holdingLease()) {
            List<Member> toDown = List.copyOf(unreachable);
            downMembersSelfLast(toDown);
            updateReleaseConditionAfterDowning(toDown, lm);
        } else {
            downMembersSelfLast(members.stream()
                    .filter(m -> !unreachable.contains(m)
                            && m.status() != MemberStatus.Down && m.status() != MemberStatus.Exiting)
                    .toList());
            releaseLeaseCondition = NoLease.INSTANCE;
        }
        firstReachabilityChangeNanos = 0L;
        unstashAll();
        getContext().become(createReceive());
    }

    private void updateReleaseConditionAfterDowning(List<Member> downed, LeaseMajority lm) {
        Set<UniqueAddress> downedUas = new HashSet<>();
        for (Member m : downed) {
            downedUas.add(m.uniqueAddress());
        }
        if (releaseLeaseCondition instanceof WhenMembersRemoved(Set<UniqueAddress> existing)) {
            Set<UniqueAddress> merged = new HashSet<>(existing);
            merged.addAll(downedUas);
            releaseLeaseCondition = new WhenMembersRemoved(Set.copyOf(merged));
        } else if (downedUas.isEmpty()) {
            releaseLeaseCondition = new WhenTimeElapsed(System.nanoTime() + lm.releaseAfter().toNanos());
        } else {
            releaseLeaseCondition = new WhenMembersRemoved(Set.copyOf(downedUas));
        }
    }

    private void checkReleaseLeaseWhenRemoved(UniqueAddress removed) {
        if (releaseLeaseCondition instanceof WhenMembersRemoved(Set<UniqueAddress> nodes) && nodes.contains(removed)) {
            Set<UniqueAddress> remaining = new HashSet<>(nodes);
            remaining.remove(removed);
            if (remaining.isEmpty() && strategy instanceof LeaseMajority lm) {
                releaseLeaseCondition = new WhenTimeElapsed(System.nanoTime() + lm.releaseAfter().toNanos());
            } else {
                releaseLeaseCondition = new WhenMembersRemoved(Set.copyOf(remaining));
            }
        }
    }

    private void checkReleaseLeaseByTime() {
        if (lease != null && releaseLeaseCondition instanceof WhenTimeElapsed(long deadline)
                && System.nanoTime() - deadline >= 0L) {
            ActorRef self = getSelf();
            lease.release().whenComplete((released, err) ->
                    self.tell(new ReleaseLeaseResult(err == null && Boolean.TRUE.equals(released)), ActorRef.noSender));
        }
    }

    private io.github.espen7.tapio.event.LoggingAdapter log() {
        return io.github.espen7.tapio.event.Logging.getLogger(getContext().getSystem(), getSelf().path().toString(), getClass());
    }
}
