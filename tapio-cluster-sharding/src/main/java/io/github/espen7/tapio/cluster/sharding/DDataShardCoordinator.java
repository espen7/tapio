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

import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.StashSupport;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.ClusterEvent;
import io.github.espen7.tapio.cluster.ddata.LWWRegister;
import io.github.espen7.tapio.cluster.ddata.LWWRegisterKey;
import io.github.espen7.tapio.cluster.ddata.Replicator;
import io.github.espen7.tapio.cluster.ddata.SelfUniqueAddress;
import io.github.espen7.tapio.cluster.sharding.internal.RememberEntitiesStore;
import io.github.espen7.tapio.dispatch.DequeBasedMessageQueueSemantics;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

/**
 * INTERNAL API：基于 DData {@link LWWRegister} 存储状态的集群分片协调器实现。
 */
@InternalApi
public final class DDataShardCoordinator extends ShardCoordinator
        implements RequiresMessageQueue<DequeBasedMessageQueueSemantics> {

    private enum RememberEntitiesStoreStopped {
        INSTANCE
    }

    private record RememberEntitiesTimeout(String shardId) {
    }

    private enum RememberEntitiesLoadTimeout {
        INSTANCE
    }

    private record PendingGetShardHome(ActorRef sender, Internal.GetShardHome request) {
    }

    private static final String REMEMBER_ENTITIES_TIMEOUT_KEY = "RememberEntityTimeout";

    private final StashSupport stashSupport = new StashSupport(getContext(), getSelf());
    private final boolean verboseDebug;
    private final ActorRef replicator;
    private final SelfUniqueAddress selfUniqueAddress;
    private final LWWRegisterKey<State> stateKey;
    private final Replicator.ReadConsistency stateReadConsistency;
    private final Replicator.WriteConsistency stateWriteConsistency;
    private final State initEmptyState;
    private final ActorRef rememberEntitiesStore;
    private final boolean rememberEntities;

    private boolean terminating = false;
    private final Set<PendingGetShardHome> getShardHomeRequests = new LinkedHashSet<>();
    private int initialStateRetries = 0;
    private int updateStateRetries = 0;

    public DDataShardCoordinator(
            String typeName,
            ClusterShardingSettings settings,
            ShardAllocationStrategy allocationStrategy,
            ActorRef replicator,
            int majorityMinCap,
            RememberEntitiesStore.Provider rememberEntitiesProvider) {
        super(typeName, settings, allocationStrategy);
        this.verboseDebug = getContext().getSystem().settings().config()
                .getBoolean("tapio.cluster.sharding.verbose-debug-logging");
        this.replicator = replicator;
        this.selfUniqueAddress = new SelfUniqueAddress(cluster.selfUniqueAddress());
        this.stateKey = LWWRegisterKey.create(typeName + "CoordinatorState");
        int readAdditional = settings.tuningParameters().coordinatorStateReadMajorityPlus();
        this.stateReadConsistency = readAdditional == Integer.MAX_VALUE
                ? new Replicator.ReadAll(settings.tuningParameters().waitingForStateTimeout())
                : new Replicator.ReadMajorityPlus(
                        settings.tuningParameters().waitingForStateTimeout(), readAdditional, majorityMinCap);
        int writeAdditional = settings.tuningParameters().coordinatorStateWriteMajorityPlus();
        this.stateWriteConsistency = writeAdditional == Integer.MAX_VALUE
                ? new Replicator.WriteAll(settings.tuningParameters().updatingStateTimeout())
                : new Replicator.WriteMajorityPlus(
                        settings.tuningParameters().updatingStateTimeout(), writeAdditional, majorityMinCap);
        this.initEmptyState = State.EMPTY.withRememberEntities(settings.rememberEntities());
        if (rememberEntitiesProvider != null) {
            log().debug("{}: Starting remember entities store from provider {}", typeName, rememberEntitiesProvider);
            ActorRef store = getContext().actorOf(
                    rememberEntitiesProvider.coordinatorStoreProps(), "RememberEntitiesStore");
            getContext().watchWith(store, RememberEntitiesStoreStopped.INSTANCE);
            this.rememberEntitiesStore = store;
            this.rememberEntities = true;
        } else {
            this.rememberEntitiesStore = null;
            this.rememberEntities = false;
        }
        cluster.subscribe(
                getSelf(),
                ClusterEvent.SubscriptionInitialStateMode.InitialStateAsEvents,
                ClusterEvent.ClusterShuttingDown.class);
        getCoordinatorState();
        if (settings.rememberEntities()) {
            getAllRememberedShards();
        }
    }

    @Override
    public Receive createReceive() {
        return waitingForInitialState(Set.of());
    }

    @Override
    public void postStop() throws Exception {
        try {
            stashSupport.unstashAll();
        } finally {
            super.postStop();
        }
    }

    private Receive waitingForInitialState(Set<String> rememberedShards) {
        return receiveBuilder()
                .match(Replicator.GetSuccess.class, gs -> gs.key().equals(stateKey), gs -> {
                    @SuppressWarnings("unchecked")
                    LWWRegister<State> reg = (LWWRegister<State>) gs.dataValue();
                    State existingState = reg.value().withRememberEntities(settings.rememberEntities());
                    if (verboseDebug) {
                        log().debug("{}: Received initial coordinator state [{}]", typeName, existingState);
                    } else {
                        log().debug("{}: Received initial coordinator state with [{}] shards",
                                typeName, existingState.shards().size() + existingState.unallocatedShards().size());
                    }
                    onInitialState(existingState, rememberedShards);
                })
                .match(Replicator.GetFailure.class, gf -> gf.key().equals(stateKey), gf -> {
                    initialStateRetries++;
                    String template =
                            "{}: The ShardCoordinator was unable to get an initial state within 'waiting-for-state-timeout': {} millis (retrying). Has ClusterSharding been started on all nodes?";
                    if (initialStateRetries == 1) {
                        log().info(template, typeName, stateReadConsistency.timeout().toMillis());
                    } else if (initialStateRetries < 5) {
                        log().warning(template, typeName, stateReadConsistency.timeout().toMillis());
                    } else {
                        log().error(template, typeName, stateReadConsistency.timeout().toMillis());
                    }
                    getCoordinatorState();
                })
                .match(Replicator.NotFound.class, nf -> nf.key().equals(stateKey), nf -> {
                    log().debug("{}: Initial coordinator is empty.", typeName);
                    onInitialState(this.state, rememberedShards);
                })
                .match(RememberEntitiesStore.CoordinatorStore.RememberedShards.class, rs -> {
                    log().debug("{}: Received [{}] remembered shard ids (when waitingForInitialState)",
                            typeName, rs.shards().size());
                    getContext().become(waitingForInitialState(rs.shards()));
                    getTimers().cancel(REMEMBER_ENTITIES_TIMEOUT_KEY);
                })
                .match(RememberEntitiesLoadTimeout.class, ignored -> getAllRememberedShards())
                .match(Internal.Terminate.class, ignored -> {
                    log().debug("{}: Received termination message while waiting for state", typeName);
                    getContext().stop(getSelf());
                })
                .match(Internal.Register.class, reg -> log().debug(
                        "{}: ShardRegion tried to register but ShardCoordinator not initialized yet: [{}]",
                        typeName, reg.shardRegion()))
                .match(Internal.RegisterProxy.class, reg -> log().debug(
                        "{}: ShardRegion proxy tried to register but ShardCoordinator not initialized yet: [{}]",
                        typeName, reg.shardRegionProxy()))
                .build()
                .orElse(receiveTerminated());
    }

    private State mergeRememberedShards(State target, Set<String> rememberedShards) {
        Set<String> newUnallocated = new HashSet<>(target.unallocatedShards());
        for (String shardId : rememberedShards) {
            if (!target.shards().containsKey(shardId)) {
                newUnallocated.add(shardId);
            }
        }
        return target.withUnallocatedShards(newUnallocated);
    }

    private void onInitialState(State loadedState, Set<String> rememberedShards) {
        this.state = (settings.rememberEntities() && !rememberedShards.isEmpty())
                ? mergeRememberedShards(loadedState, rememberedShards)
                : loadedState;
        if (this.state.isEmpty()) {
            activate();
        } else {
            getContext().become(waitingForStateInitialized());
            watchStateActors();
        }
    }

    private Receive waitingForStateInitialized() {
        return receiveBuilder()
                .match(Internal.StateInitialized.class, ignored -> {
                    unstashOneGetShardHomeRequest();
                    stashSupport.unstashAll();
                    stateInitialized();
                    activate();
                })
                .match(Internal.GetShardHome.class, g -> stashGetShardHomeRequest(getSender(), g))
                .match(Internal.Terminate.class, ignored -> {
                    log().debug("{}: Received termination message while waiting for state initialized", typeName);
                    getContext().stop(getSelf());
                })
                .match(RememberEntitiesStore.CoordinatorStore.RememberedShards.class, rs -> {
                    log().debug("{}: Received [{}] remembered shard ids (when waitingForStateInitialized)",
                            typeName, rs.shards().size());
                    if (!rs.shards().isEmpty()) {
                        state = mergeRememberedShards(state, rs.shards());
                    }
                    getTimers().cancel(REMEMBER_ENTITIES_TIMEOUT_KEY);
                })
                .match(RememberEntitiesLoadTimeout.class, ignored -> getAllRememberedShards())
                .match(RememberEntitiesStoreStopped.class, ignored -> onRememberEntitiesStoreStopped())
                .matchAny(ignored -> stashSupport.stash())
                .build();
    }

    private <E extends Internal.DomainEvent> Receive waitingForUpdate(
            E evt,
            Optional<String> shardId,
            boolean waitingForStateWrite,
            boolean waitingForRememberShard,
            Consumer<E> afterUpdateCallback) {
        return receiveBuilder()
                .match(Replicator.UpdateSuccess.class,
                        us -> us.key().equals(stateKey)
                                && us.request().isPresent()
                                && evt.equals(us.request().get()),
                        us -> {
                            updateStateRetries = 0;
                            if (!waitingForRememberShard) {
                                log().debug("{}: The coordinator state was successfully updated with {}",
                                        typeName, evt);
                                if (shardId.isPresent()) {
                                    getTimers().cancel(REMEMBER_ENTITIES_TIMEOUT_KEY);
                                }
                                unbecomeAfterUpdate(evt, afterUpdateCallback);
                            } else {
                                log().debug(
                                        "{}: The coordinator state was successfully updated with {}, waiting for remember shard update",
                                        typeName, evt);
                                getContext().become(waitingForUpdate(
                                        evt, shardId, false, true, afterUpdateCallback));
                            }
                        })
                .match(Replicator.UpdateTimeout.class,
                        ut -> ut.key().equals(stateKey)
                                && ut.request().isPresent()
                                && evt.equals(ut.request().get()),
                        ut -> {
                            updateStateRetries++;
                            String template = typeName
                                    + ": The ShardCoordinator was unable to update a distributed state within 'updating-state-timeout': "
                                    + stateWriteConsistency.timeout().toMillis() + " millis ("
                                    + (terminating ? "terminating" : "retrying")
                                    + "). Attempt " + updateStateRetries
                                    + ". Perhaps the ShardRegion has not started on all active nodes yet? event=" + evt;
                            if (updateStateRetries < 5) {
                                log().warning(template);
                            } else {
                                log().error(template);
                            }
                            if (terminating) {
                                getContext().stop(getSelf());
                            } else {
                                sendCoordinatorStateUpdate(evt);
                            }
                        })
                .match(Replicator.ModifyFailure.class, mf -> {
                    log().error(
                            mf.cause(),
                            "{}: The ShardCoordinator was unable to update a distributed state {} with error {} and event {}. {}",
                            typeName,
                            mf.key(),
                            mf.errorMessage(),
                            evt,
                            terminating
                                    ? "Coordinator will be terminated due to Terminate message received"
                                    : "Coordinator will be restarted");
                    if (terminating) {
                        getContext().stop(getSelf());
                    } else if (mf.cause() instanceof RuntimeException re) {
                        throw re;
                    } else if (mf.cause() instanceof Error err) {
                        throw err;
                    } else {
                        throw new RuntimeException(mf.cause());
                    }
                })
                .match(Internal.GetShardHome.class, g -> {
                    if (!handleGetShardHome(g.shard())) {
                        stashGetShardHomeRequest(getSender(), g);
                    }
                })
                .match(Internal.Terminate.class, ignored -> {
                    log().debug("{}: The ShardCoordinator received termination message while waiting for update",
                            typeName);
                    terminating = true;
                    stashSupport.stash();
                })
                .match(RememberEntitiesStore.CoordinatorStore.UpdateDone.class, ud -> {
                    String shard = ud.shardId();
                    if (shardId.isEmpty() || !shardId.get().equals(shard)) {
                        log().warning(
                                "{}: Saw remember entities update complete for shard id [{}], while waiting for [{}]",
                                typeName, shard, shardId.orElse(""));
                    } else if (!waitingForStateWrite) {
                        log().debug("{}: The ShardCoordinator saw remember shard start successfully written {}",
                                typeName, evt);
                        getTimers().cancel(REMEMBER_ENTITIES_TIMEOUT_KEY);
                        unbecomeAfterUpdate(evt, afterUpdateCallback);
                    } else {
                        log().debug(
                                "{}: The ShardCoordinator saw remember shard start successfully written {}, waiting for state update",
                                typeName, evt);
                        getContext().become(waitingForUpdate(
                                evt, shardId, true, false, afterUpdateCallback));
                    }
                })
                .match(RememberEntitiesStore.CoordinatorStore.UpdateFailed.class, uf -> {
                    String shard = uf.shardId();
                    if (shardId.isPresent() && shardId.get().equals(shard)) {
                        onRememberEntitiesUpdateFailed(shard);
                    } else {
                        log().warning(
                                "{}: Got an remember entities update failed for [{}] while waiting for [{}], ignoring",
                                typeName, shard, shardId.orElse(""));
                    }
                })
                .match(RememberEntitiesTimeout.class, rt -> {
                    String shard = rt.shardId();
                    if (shardId.isPresent() && shardId.get().equals(shard)) {
                        onRememberEntitiesUpdateFailed(shard);
                    } else {
                        log().warning(
                                "{}: Got an remember entities update timeout for [{}] while waiting for [{}], ignoring",
                                typeName, shard, shardId.orElse(""));
                    }
                })
                .match(RememberEntitiesStoreStopped.class, ignored -> onRememberEntitiesStoreStopped())
                .match(RememberEntitiesStore.CoordinatorStore.RememberedShards.class, ignored -> {
                    log().debug("{}: Late arrival of remembered shards while waiting for update, stashing", typeName);
                    stashSupport.stash();
                })
                .matchAny(ignored -> stashSupport.stash())
                .build();
    }

    private <E extends Internal.DomainEvent> void unbecomeAfterUpdate(E evt, Consumer<E> afterUpdateCallback) {
        getContext().unbecome();
        afterUpdateCallback.accept(evt);
        if (verboseDebug) {
            log().debug("{}: New coordinator state after [{}]: [{}]", typeName, evt, state);
        }
        unstashOneGetShardHomeRequest();
        stashSupport.unstashAll();
    }

    private void stashGetShardHomeRequest(ActorRef sender, Internal.GetShardHome request) {
        log().debug(
                "{}: GetShardHome [{}] request from [{}] stashed, because waiting for initial state or update of state. It will be handled afterwards.",
                typeName, request.shard(), sender);
        getShardHomeRequests.add(new PendingGetShardHome(sender, request));
    }

    @Override
    protected void unstashOneGetShardHomeRequest() {
        var it = getShardHomeRequests.iterator();
        if (it.hasNext()) {
            PendingGetShardHome entry = it.next();
            it.remove();
            getSelf().tell(entry.request(), entry.sender());
        }
    }

    private void activate() {
        getContext().become(active().orElse(receiveLateRememberedEntities()));
        log().info("{}: ShardCoordinator was moved to the active state with [{}] shards",
                typeName, state.shards().size());
        if (verboseDebug) {
            log().debug("{}: Full ShardCoordinator initial state {}", typeName, state);
        }
    }

    private Receive receiveLateRememberedEntities() {
        return receiveBuilder()
                .match(RememberEntitiesStore.CoordinatorStore.RememberedShards.class, rs -> {
                    log().debug("{}: Received [{}] remembered shard ids (after state initialized)",
                            typeName, rs.shards().size());
                    if (!rs.shards().isEmpty()) {
                        state = mergeRememberedShards(state, rs.shards());
                        allocateShardHomesForRememberEntities();
                    }
                    getTimers().cancel(REMEMBER_ENTITIES_TIMEOUT_KEY);
                })
                .match(RememberEntitiesLoadTimeout.class, ignored -> getAllRememberedShards())
                .build();
    }

    @Override
    protected <E extends Internal.DomainEvent> void update(E evt, Consumer<E> callback) {
        sendCoordinatorStateUpdate(evt);
        Receive waitingReceive;
        if (evt instanceof Internal.ShardHomeAllocated s && rememberEntities && !state.shards().containsKey(s.shard())) {
            rememberShardAllocated(s.shard());
            waitingReceive = waitingForUpdate(evt, Optional.of(s.shard()), true, true, callback);
        } else {
            waitingReceive = waitingForUpdate(evt, Optional.empty(), true, false, callback);
        }
        getContext().become(waitingReceive, false);
    }

    private void getCoordinatorState() {
        replicator.tell(new Replicator.Get<>(stateKey, stateReadConsistency, Optional.empty()), getSelf());
    }

    private void getAllRememberedShards() {
        getTimers().startSingleTimer(
                REMEMBER_ENTITIES_TIMEOUT_KEY,
                RememberEntitiesLoadTimeout.INSTANCE,
                settings.tuningParameters().waitingForStateTimeout());
        if (rememberEntitiesStore != null) {
            rememberEntitiesStore.tell(RememberEntitiesStore.CoordinatorStore.GetShards.INSTANCE, getSelf());
        }
    }

    private void sendCoordinatorStateUpdate(Internal.DomainEvent evt) {
        State nextState = state.updated(evt);
        if (verboseDebug) {
            log().debug("{}: Storing new coordinator state [{}]", typeName, nextState);
        }
        replicator.tell(new Replicator.Update<>(
                stateKey,
                LWWRegister.create(selfUniqueAddress, initEmptyState),
                stateWriteConsistency,
                Optional.of(evt),
                reg -> reg.withValue(selfUniqueAddress, nextState)), getSelf());
    }

    private void rememberShardAllocated(String newShard) {
        log().debug("{}: Remembering shard allocation [{}]", typeName, newShard);
        if (rememberEntitiesStore != null) {
            rememberEntitiesStore.tell(new RememberEntitiesStore.CoordinatorStore.AddShard(newShard), getSelf());
        }
        getTimers().startSingleTimer(
                REMEMBER_ENTITIES_TIMEOUT_KEY,
                new RememberEntitiesTimeout(newShard),
                settings.tuningParameters().updatingStateTimeout());
    }

    @Override
    protected Receive receiveTerminated() {
        return super.receiveTerminated().orElse(
                receiveBuilder()
                        .match(RememberEntitiesStoreStopped.class, ignored -> onRememberEntitiesStoreStopped())
                        .build());
    }

    private void onRememberEntitiesUpdateFailed(String shardId) {
        log().error(
                "{}: The ShardCoordinator was unable to update remembered shard [{}] within 'updating-state-timeout': {} millis, {}",
                typeName,
                shardId,
                settings.tuningParameters().updatingStateTimeout().toMillis(),
                terminating ? "terminating" : "retrying");
        if (terminating) {
            getContext().stop(getSelf());
        } else {
            rememberShardAllocated(shardId);
        }
    }

    private void onRememberEntitiesStoreStopped() {
        log().error("{}: The ShardCoordinator stopping because the remember entities store stopped", typeName);
        getContext().stop(getSelf());
    }
}
