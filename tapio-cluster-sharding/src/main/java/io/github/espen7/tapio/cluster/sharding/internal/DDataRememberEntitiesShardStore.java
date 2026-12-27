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
package io.github.espen7.tapio.cluster.sharding.internal;

import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.StashSupport;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ddata.ORSet;
import io.github.espen7.tapio.cluster.ddata.ORSetKey;
import io.github.espen7.tapio.cluster.ddata.Replicator;
import io.github.espen7.tapio.cluster.ddata.SelfUniqueAddress;
import io.github.espen7.tapio.cluster.sharding.ClusterShardingSettings;
import io.github.espen7.tapio.dispatch.DequeBasedMessageQueueSemantics;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：基于 DData（拆分为 5 个 {@link ORSetKey}）的分片记住实体存储 Actor。
 */
@InternalApi
public final class DDataRememberEntitiesShardStore extends AbstractLoggingActor
        implements RequiresMessageQueue<DequeBasedMessageQueueSemantics> {

    private static final int NUMBER_OF_KEYS = 5;
    private static final int MAX_UPDATE_ATTEMPTS = 3;

    public static Props props(
            String shardId,
            String typeName,
            ClusterShardingSettings settings,
            ActorRef replicator,
            int majorityMinCap) {
        return Props.create(DDataRememberEntitiesShardStore.class,
                () -> new DDataRememberEntitiesShardStore(shardId, typeName, settings, replicator, majorityMinCap));
    }

    @SuppressWarnings("unchecked")
    private static ORSetKey<String>[] stateKeys(String typeName, String shardId) {
        ORSetKey<String>[] result = new ORSetKey[NUMBER_OF_KEYS];
        for (int i = 0; i < NUMBER_OF_KEYS; i++) {
            result[i] = ORSetKey.create("shard-" + typeName + "-" + shardId + "-" + i);
        }
        return result;
    }

    private sealed interface Evt permits Started, Stopped {
        String id();
    }

    private record Started(String id) implements Evt {
    }

    private record Stopped(String id) implements Evt {
    }

    private record PendingUpdate(Replicator.Update<ORSet<String>> update, int retriesLeft) {
    }

    private final StashSupport stashSupport = new StashSupport(getContext(), getSelf());
    private final ActorRef replicator;
    private final SelfUniqueAddress selfUniqueAddress;
    private final ORSetKey<String>[] keys;
    private final Replicator.ReadConsistency readConsistency;
    private final Replicator.WriteConsistency writeConsistency;
    private int maxReadAttemptsLeft = 15;

    public DDataRememberEntitiesShardStore(
            String shardId,
            String typeName,
            ClusterShardingSettings settings,
            ActorRef replicator,
            int majorityMinCap) {
        this.replicator = replicator;
        Cluster cluster = Cluster.get(getContext().getSystem());
        this.selfUniqueAddress = new SelfUniqueAddress(cluster.selfUniqueAddress());
        this.keys = stateKeys(typeName, shardId);
        int readAdditional = settings.tuningParameters().coordinatorStateReadMajorityPlus();
        this.readConsistency = readAdditional == Integer.MAX_VALUE
                ? new Replicator.ReadAll(settings.tuningParameters().waitingForStateTimeout())
                : new Replicator.ReadMajorityPlus(
                        settings.tuningParameters().waitingForStateTimeout(), readAdditional, majorityMinCap);
        int writeAdditional = settings.tuningParameters().coordinatorStateWriteMajorityPlus();
        java.time.Duration writeTimeout = settings.tuningParameters().updatingStateTimeout().dividedBy(4);
        this.writeConsistency = writeAdditional == Integer.MAX_VALUE
                ? new Replicator.WriteAll(writeTimeout)
                : new Replicator.WriteMajorityPlus(writeTimeout, writeAdditional, majorityMinCap);

        if (log().isDebugEnabled()) {
            log().debug(
                    "Starting up DDataRememberEntitiesStore, read timeout: [{}], write timeout: [{}], majority min cap: [{}]",
                    settings.tuningParameters().waitingForStateTimeout(),
                    settings.tuningParameters().updatingStateTimeout(),
                    majorityMinCap);
        }
        loadAllEntities();
    }

    private ORSetKey<String> keyFor(String entityId) {
        int i = Math.abs(entityId.hashCode() % NUMBER_OF_KEYS);
        return keys[i];
    }

    private void loadAllEntities() {
        for (int i = 0; i < NUMBER_OF_KEYS; i++) {
            replicator.tell(new Replicator.Get<>(keys[i], readConsistency, Optional.of(i)), getSelf());
        }
    }

    @Override
    public Receive createReceive() {
        return waitingForAllEntityIds(Set.of(), Set.of(), Optional.empty());
    }

    @Override
    public void postStop() throws Exception {
        try {
            stashSupport.unstashAll();
        } finally {
            super.postStop();
        }
    }

    private Receive idle() {
        return receiveBuilder()
                .match(RememberEntitiesStore.ShardStore.GetEntities.class, ignored -> log().debug(
                        "Remember entities shard store got another get entities request after responding to one, not expected/supported, ignoring"))
                .match(RememberEntitiesStore.ShardStore.Update.class, this::onUpdate)
                .build();
    }

    private Receive waitingForAllEntityIds(
            Set<Integer> gotKeys,
            Set<String> ids,
            Optional<ActorRef> shardWaiting) {
        return receiveBuilder()
                .match(Replicator.GetSuccess.class, gs -> gs.request().isPresent() && gs.request().get() instanceof Integer,
                        gs -> {
                            int i = (Integer) gs.request().get();
                            @SuppressWarnings("unchecked")
                            ORSet<String> set = (ORSet<String>) gs.dataValue();
                            receiveOne(i, set.elements(), gotKeys, ids, shardWaiting);
                        })
                .match(Replicator.NotFound.class, nf -> nf.request().isPresent() && nf.request().get() instanceof Integer,
                        nf -> {
                            int i = (Integer) nf.request().get();
                            receiveOne(i, Set.of(), gotKeys, ids, shardWaiting);
                        })
                .match(Replicator.GetFailure.class, gf -> gf.request().isPresent() && gf.request().get() instanceof Integer,
                        gf -> {
                            int i = (Integer) gf.request().get();
                            maxReadAttemptsLeft--;
                            if (maxReadAttemptsLeft > 0) {
                                log().warning(
                                        "Remember entities shard store unable to get an initial state within 'waiting-for-state-timeout' for key [{}], retrying",
                                        gf.key());
                                replicator.tell(new Replicator.Get<>(keys[i], readConsistency, Optional.of(i)), getSelf());
                            } else {
                                log().error(
                                        "Remember entities shard store unable to get an initial state within 'waiting-for-state-timeout' giving up after retrying: [{}] using [{}] (key [{}])",
                                        readConsistency.timeout(),
                                        readConsistency,
                                        gf.key());
                                getContext().stop(getSelf());
                            }
                        })
                .match(Replicator.GetDataDeleted.class, ignored -> {
                    log().error("Remember entities shard store unable to get an initial state because it was deleted");
                    getContext().stop(getSelf());
                })
                .match(RememberEntitiesStore.ShardStore.Update.class, upd -> log().warning(
                        "Remember entities shard store got an update before load of initial entities completed, dropping update: [{}]",
                        upd))
                .match(RememberEntitiesStore.ShardStore.GetEntities.class, ignored -> {
                    if (gotKeys.size() == NUMBER_OF_KEYS) {
                        log().debug("Remember entities shard store got request from shard, sending remembered entities");
                        getSender().tell(new RememberEntitiesStore.ShardStore.RememberedEntities(ids), getSelf());
                        getContext().become(idle());
                        stashSupport.unstashAll();
                    } else {
                        log().debug(
                                "Remember entities shard store got request from shard, waiting for all remembered entities to arrive");
                        getContext().become(waitingForAllEntityIds(gotKeys, ids, Optional.of(getSender())));
                    }
                })
                .matchAny(ignored -> stashSupport.stash())
                .build();
    }

    private void receiveOne(
            int i,
            Set<String> idsForKey,
            Set<Integer> gotKeys,
            Set<String> ids,
            Optional<ActorRef> shardWaiting) {
        Set<Integer> newGotKeys = new HashSet<>(gotKeys);
        newGotKeys.add(i);
        Set<String> newIds = new HashSet<>(ids);
        newIds.addAll(idsForKey);
        Set<Integer> immGotKeys = Set.copyOf(newGotKeys);
        Set<String> immIds = Set.copyOf(newIds);
        if (immGotKeys.size() == NUMBER_OF_KEYS) {
            if (shardWaiting.isPresent()) {
                log().debug("Shard waiting for remembered entities, sending remembered and going idle");
                shardWaiting.get().tell(new RememberEntitiesStore.ShardStore.RememberedEntities(immIds), getSelf());
                getContext().become(idle());
                stashSupport.unstashAll();
            } else {
                log().debug("Got remembered entities, waiting for shard to request them");
                getContext().become(waitingForAllEntityIds(immGotKeys, immIds, Optional.empty()));
            }
        } else {
            getContext().become(waitingForAllEntityIds(immGotKeys, immIds, shardWaiting));
        }
    }

    private void onUpdate(RememberEntitiesStore.ShardStore.Update update) {
        Map<ORSetKey<String>, Set<Evt>> grouped = new HashMap<>();
        for (String id : update.started()) {
            grouped.computeIfAbsent(keyFor(id), k -> new HashSet<>()).add(new Started(id));
        }
        for (String id : update.stopped()) {
            grouped.computeIfAbsent(keyFor(id), k -> new HashSet<>()).add(new Stopped(id));
        }
        if (grouped.isEmpty()) {
            getSender().tell(
                    new RememberEntitiesStore.ShardStore.UpdateDone(update.started(), update.stopped()),
                    getSelf());
            return;
        }
        Map<Set<Evt>, PendingUpdate> ddataUpdates = new HashMap<>();
        for (Map.Entry<ORSetKey<String>, Set<Evt>> entry : grouped.entrySet()) {
            Set<Evt> evts = Set.copyOf(entry.getValue());
            Replicator.Update<ORSet<String>> repUpdate = new Replicator.Update<>(
                    entry.getKey(),
                    ORSet.create(),
                    writeConsistency,
                    Optional.of(evts),
                    existing -> {
                        ORSet<String> acc = existing;
                        for (Evt evt : evts) {
                            if (evt instanceof Started s) {
                                acc = acc.add(selfUniqueAddress, s.id());
                            } else if (evt instanceof Stopped s) {
                                acc = acc.remove(selfUniqueAddress, s.id());
                            }
                        }
                        return acc;
                    });
            ddataUpdates.put(evts, new PendingUpdate(repUpdate, MAX_UPDATE_ATTEMPTS));
        }
        for (PendingUpdate pending : ddataUpdates.values()) {
            replicator.tell(pending.update(), getSelf());
        }
        getContext().become(waitingForUpdates(getSender(), update, ddataUpdates));
    }

    private Receive waitingForUpdates(
            ActorRef requester,
            RememberEntitiesStore.ShardStore.Update update,
            Map<Set<Evt>, PendingUpdate> updatesLeft) {
        return receiveBuilder()
                .match(Replicator.UpdateSuccess.class,
                        us -> us.request().isPresent() && us.request().get() instanceof Set<?>,
                        us -> {
                            @SuppressWarnings("unchecked")
                            Set<Evt> evts = (Set<Evt>) us.request().get();
                            log().debug("Remember entities shard store state was successfully updated for [{}]", evts);
                            Map<Set<Evt>, PendingUpdate> remaining = new HashMap<>(updatesLeft);
                            remaining.remove(evts);
                            if (remaining.isEmpty()) {
                                requester.tell(
                                        new RememberEntitiesStore.ShardStore.UpdateDone(
                                                update.started(), update.stopped()),
                                        getSelf());
                                getContext().become(idle());
                            } else {
                                getContext().become(waitingForUpdates(requester, update, remaining));
                            }
                        })
                .match(Replicator.UpdateTimeout.class,
                        ut -> ut.request().isPresent() && ut.request().get() instanceof Set<?>,
                        ut -> {
                            @SuppressWarnings("unchecked")
                            Set<Evt> evts = (Set<Evt>) ut.request().get();
                            PendingUpdate pending = updatesLeft.get(evts);
                            if (pending == null) {
                                return;
                            }
                            if (pending.retriesLeft() > 0) {
                                log().debug(
                                        "Remember entities shard store retrying update because of write timeout, tries left [{}]",
                                        pending.retriesLeft());
                                replicator.tell(pending.update(), getSelf());
                                Map<Set<Evt>, PendingUpdate> next = new HashMap<>(updatesLeft);
                                next.put(evts, new PendingUpdate(pending.update(), pending.retriesLeft() - 1));
                                getContext().become(waitingForUpdates(requester, update, next));
                            } else {
                                log().error(
                                        "Remember entities shard store unable to update state, within 'updating-state-timeout'= [{}], gave up after [{}] retries",
                                        writeConsistency.timeout(),
                                        MAX_UPDATE_ATTEMPTS);
                                getContext().stop(getSelf());
                            }
                        })
                .match(Replicator.ModifyFailure.class, mf -> {
                    log().error(mf.cause(),
                            "Remember entities shard store unable to update state, due to modify failure: {}",
                            mf.errorMessage());
                    getContext().stop(getSelf());
                })
                .match(Replicator.UpdateDataDeleted.class, ignored -> {
                    log().error("Remember entities shard store unable to update state, due to delete");
                    getContext().stop(getSelf());
                })
                .match(RememberEntitiesStore.ShardStore.Update.class, upd -> log().warning(
                        "Remember entities shard store got a new update before write of previous completed, dropping update: [{}]",
                        upd))
                .build();
    }
}
