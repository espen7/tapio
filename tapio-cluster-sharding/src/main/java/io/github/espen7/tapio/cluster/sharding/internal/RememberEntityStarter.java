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

import io.github.espen7.tapio.actor.AbstractLoggingActorWithTimers;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.sharding.ClusterShardingSettings;
import io.github.espen7.tapio.cluster.sharding.Shard;
import io.github.espen7.tapio.cluster.sharding.ShardRegion;

import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/**
 * INTERNAL API：当启用记住实体时，负责分批或一次性启动记住实体并追踪迁移结果的执行 Actor。
 */
@InternalApi
public final class RememberEntityStarter extends AbstractLoggingActorWithTimers {

    private record StartBatch(int batchSize) implements NoSerializationVerificationNeeded {
    }

    private enum ResendUnAcked implements NoSerializationVerificationNeeded {
        INSTANCE
    }

    /**
     * 创建 {@link RememberEntityStarter} 的 {@link Props}。
     */
    public static Props props(
            ActorRef region,
            ActorRef shard,
            String shardId,
            Set<String> ids,
            boolean isConstantStrategy,
            ClusterShardingSettings settings) {
        return Props.create(RememberEntityStarter.class,
                () -> new RememberEntityStarter(region, shard, shardId, ids, isConstantStrategy, settings));
    }

    private final ActorRef region;
    private final ActorRef shard;
    private final String shardId;
    private final Set<String> idsLeftToStart = new LinkedHashSet<>();
    private final Set<String> waitingForAck = new HashSet<>();
    private final Set<String> entitiesMoved = new HashSet<>();

    private RememberEntityStarter(
            ActorRef region,
            ActorRef shard,
            String shardId,
            Set<String> ids,
            boolean constantStrategy,
            ClusterShardingSettings settings) {
        this.region = Objects.requireNonNull(region, "region");
        this.shard = Objects.requireNonNull(shard, "shard");
        this.shardId = Objects.requireNonNull(shardId, "shardId");
        Objects.requireNonNull(ids, "ids");
        if (ids.isEmpty()) {
            throw new IllegalArgumentException("requirement failed: ids must not be empty");
        }
        ClusterShardingSettings.TuningParameters tuning = settings.tuningParameters();
        log().debug(
                "Shard [{}] starting [{}] remembered entities using strategy [{}]",
                shardId,
                ids.size(),
                tuning.entityRecoveryStrategy());

        if (constantStrategy) {
            idsLeftToStart.addAll(ids);
            getTimers().startTimerWithFixedDelay(
                    "constant",
                    new StartBatch(tuning.entityRecoveryConstantRateStrategyNumberOfEntities()),
                    tuning.entityRecoveryConstantRateStrategyFrequency());
            startBatch(tuning.entityRecoveryConstantRateStrategyNumberOfEntities());
        } else {
            startBatch(ids);
        }
        getTimers().startTimerWithFixedDelay("retry", ResendUnAcked.INSTANCE, tuning.retryInterval());
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(StartBatch.class, sb -> startBatch(sb.batchSize()))
                .match(ShardRegion.StartEntityAck.class, ack -> onAck(ack.entityId(), ack.shardId()))
                .match(ResendUnAcked.class, ignored -> retryUnacked())
                .build();
    }

    private void onAck(String entityId, String ackFromShardId) {
        idsLeftToStart.remove(entityId);
        waitingForAck.remove(entityId);
        if (!shardId.equals(ackFromShardId)) {
            entitiesMoved.add(entityId);
        }
        if (waitingForAck.isEmpty() && idsLeftToStart.isEmpty()) {
            if (!entitiesMoved.isEmpty()) {
                log().info("Found [{}] entities moved to new shard(s)", entitiesMoved.size());
                shard.tell(new Shard.EntitiesMovedToOtherShard(Set.copyOf(entitiesMoved)), getSelf());
            }
            getContext().stop(getSelf());
        }
    }

    private void startBatch(int batchSize) {
        log().debug("Starting batch of [{}] remembered entities", batchSize);
        if (idsLeftToStart.isEmpty() || batchSize <= 0) {
            return;
        }
        Set<String> batch = new HashSet<>();
        Iterator<String> it = idsLeftToStart.iterator();
        while (it.hasNext() && batch.size() < batchSize) {
            batch.add(it.next());
            it.remove();
        }
        if (!batch.isEmpty()) {
            startBatch(batch);
        }
    }

    private void startBatch(Set<String> entityIds) {
        waitingForAck.addAll(entityIds);
        for (String entityId : entityIds) {
            region.tell(new ShardRegion.StartEntity(entityId), getSelf());
        }
    }

    private void retryUnacked() {
        if (!waitingForAck.isEmpty()) {
            log().debug("Found [{}] remembered entities waiting for StartEntityAck, retrying", waitingForAck.size());
            for (String id : waitingForAck) {
                region.tell(new ShardRegion.StartEntity(id), getSelf());
            }
        }
    }
}
