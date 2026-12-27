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
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.ddata.ORSet;
import io.github.espen7.tapio.cluster.ddata.ORSetKey;
import io.github.espen7.tapio.cluster.ddata.Replicator;
import io.github.espen7.tapio.cluster.ddata.SelfUniqueAddress;
import io.github.espen7.tapio.cluster.sharding.ClusterShardingSettings;

import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：基于 DData 的协调器记住分片存储 Actor（以 {@link ORSet} 替代未移植的 {@code GSet}）。
 */
@InternalApi
public final class DDataRememberEntitiesCoordinatorStore extends AbstractLoggingActor {

    public static Props props(
            String typeName,
            ClusterShardingSettings settings,
            ActorRef replicator,
            int majorityMinCap) {
        return Props.create(DDataRememberEntitiesCoordinatorStore.class,
                () -> new DDataRememberEntitiesCoordinatorStore(typeName, settings, replicator, majorityMinCap));
    }

    private final ActorRef replicator;
    private final SelfUniqueAddress selfUniqueAddress;
    private final ORSetKey<String> allShardsKey;
    private final Replicator.ReadConsistency readConsistency;
    private final Replicator.WriteConsistency writeConsistency;

    private int retryGetCounter = 0;
    private Set<String> allShards;
    private ActorRef coordinatorWaitingForShards;

    public DDataRememberEntitiesCoordinatorStore(
            String typeName,
            ClusterShardingSettings settings,
            ActorRef replicator,
            int majorityMinCap) {
        this.replicator = replicator;
        Cluster cluster = Cluster.get(getContext().getSystem());
        this.selfUniqueAddress = new SelfUniqueAddress(cluster.selfUniqueAddress());
        this.allShardsKey = ORSetKey.create("shard-" + typeName + "-all");
        int readAdditional = settings.tuningParameters().coordinatorStateReadMajorityPlus();
        this.readConsistency = readAdditional == Integer.MAX_VALUE
                ? new Replicator.ReadAll(settings.tuningParameters().waitingForStateTimeout())
                : new Replicator.ReadMajorityPlus(
                        settings.tuningParameters().waitingForStateTimeout(), readAdditional, majorityMinCap);
        int writeAdditional = settings.tuningParameters().coordinatorStateWriteMajorityPlus();
        this.writeConsistency = writeAdditional == Integer.MAX_VALUE
                ? new Replicator.WriteAll(settings.tuningParameters().updatingStateTimeout())
                : new Replicator.WriteMajorityPlus(
                        settings.tuningParameters().updatingStateTimeout(), writeAdditional, majorityMinCap);
        getAllShards();
    }

    private void getAllShards() {
        replicator.tell(new Replicator.Get<>(allShardsKey, readConsistency, Optional.empty()), getSelf());
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(RememberEntitiesStore.CoordinatorStore.GetShards.class, msg -> {
                    coordinatorWaitingForShards = getSender();
                    if (allShards != null) {
                        onGotAllShards(allShards);
                    }
                })
                .match(Replicator.GetSuccess.class, gs -> gs.key().equals(allShardsKey), gs -> {
                    @SuppressWarnings("unchecked")
                    ORSet<String> set = (ORSet<String>) gs.dataValue();
                    onGotAllShards(set.elements());
                })
                .match(Replicator.NotFound.class, nf -> nf.key().equals(allShardsKey),
                        nf -> onGotAllShards(Set.of()))
                .match(Replicator.GetFailure.class, gf -> gf.key().equals(allShardsKey), gf -> {
                    retryGetCounter++;
                    String template =
                            "Remember entities coordinator store unable to get initial shards within 'waiting-for-state-timeout': {} millis (retrying)";
                    if (retryGetCounter < 5) {
                        log().warning(template, readConsistency.timeout().toMillis());
                    } else {
                        log().error(template, readConsistency.timeout().toMillis());
                    }
                    getAllShards();
                })
                .match(RememberEntitiesStore.CoordinatorStore.AddShard.class, add -> {
                    ActorRef replyTo = getSender();
                    replicator.tell(new Replicator.Update<>(
                            allShardsKey,
                            ORSet.create(),
                            writeConsistency,
                            Optional.of(new AddRequest(add.shardId(), replyTo)),
                            set -> set.add(selfUniqueAddress, add.shardId())), getSelf());
                })
                .match(Replicator.UpdateSuccess.class, us -> us.key().equals(allShardsKey), us -> {
                    if (us.request().isPresent() && us.request().get() instanceof AddRequest req) {
                        log().debug("Remember entities coordinator store shards successfully updated with {}",
                                req.shardId());
                        req.replyTo().tell(
                                new RememberEntitiesStore.CoordinatorStore.UpdateDone(req.shardId()), getSelf());
                    }
                })
                .match(Replicator.UpdateTimeout.class, ut -> ut.key().equals(allShardsKey), ut -> {
                    if (ut.request().isPresent() && ut.request().get() instanceof AddRequest req) {
                        log().error(
                                "Remember entities coordinator store unable to update shards state within 'updating-state-timeout': {} millis (retrying), adding shard={}",
                                writeConsistency.timeout().toMillis(),
                                req.shardId());
                        req.replyTo().tell(
                                new RememberEntitiesStore.CoordinatorStore.UpdateFailed(req.shardId()), getSelf());
                    }
                })
                .match(Replicator.ModifyFailure.class, mf -> {
                    if (mf.request().isPresent() && mf.request().get() instanceof AddRequest req) {
                        log().error(mf.cause(),
                                "Remember entities coordinator store was unable to add shard [{}] (key [{}], failed with error: {})",
                                req.shardId(),
                                mf.key(),
                                mf.errorMessage());
                        req.replyTo().tell(
                                new RememberEntitiesStore.CoordinatorStore.UpdateFailed(req.shardId()), getSelf());
                    }
                })
                .build();
    }

    private void onGotAllShards(Set<String> shards) {
        retryGetCounter = 0;
        if (coordinatorWaitingForShards != null) {
            coordinatorWaitingForShards.tell(
                    new RememberEntitiesStore.CoordinatorStore.RememberedShards(shards), getSelf());
            coordinatorWaitingForShards = null;
            allShards = null;
        } else {
            allShards = shards;
        }
    }

    private record AddRequest(String shardId, ActorRef replyTo) {
    }
}
