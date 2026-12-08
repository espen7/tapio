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
import io.github.espen7.tapio.actor.Terminated;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.sharding.ClusterShardingSettings;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.Set;

/**
 * INTERNAL API：Region 级记住实体恢复限流管理器，确保 {@code constant} 恢复策略跨 Region 内所有分片生效。
 */
@InternalApi
public final class RememberEntityStarterManager extends AbstractLoggingActorWithTimers {

    /** 启动记住实体批量恢复命令。 */
    public record StartEntities(ActorRef shard, String shardId, Set<String> ids)
            implements NoSerializationVerificationNeeded {
        public StartEntities {
            ids = Set.copyOf(Objects.requireNonNull(ids, "ids"));
        }
    }

    private enum ContinueAfterDelay implements NoSerializationVerificationNeeded {
        INSTANCE
    }

    /**
     * 创建 {@link RememberEntityStarterManager} 的 {@link Props}。
     *
     * @param region 所属 ShardRegion 引用
     * @param settings 分片配置
     * @return Actor Props
     */
    public static Props props(ActorRef region, ClusterShardingSettings settings) {
        return Props.create(RememberEntityStarterManager.class,
                () -> new RememberEntityStarterManager(region, settings));
    }

    private final ActorRef region;
    private final ClusterShardingSettings settings;
    private final Duration delay;

    private RememberEntityStarterManager(ActorRef region, ClusterShardingSettings settings) {
        this.region = Objects.requireNonNull(region, "region");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.delay = settings.tuningParameters().entityRecoveryConstantRateStrategyFrequency();
    }

    @Override
    public Receive createReceive() {
        String strategy = settings.tuningParameters().entityRecoveryStrategy();
        return switch (strategy) {
            case "all" -> allStrategy();
            case "constant" -> constantStrategyIdle();
            default -> throw new IllegalArgumentException("Unknown entityRecoveryStrategy [" + strategy + "]");
        };
    }

    private Receive allStrategy() {
        return receiveBuilder()
                .match(StartEntities.class, s -> start(s, false))
                .match(Terminated.class, ignored -> {
                })
                .build();
    }

    private Receive constantStrategyIdle() {
        return receiveBuilder()
                .match(StartEntities.class, s -> {
                    start(s, true);
                    getContext().become(constantStrategyWaiting(new ArrayDeque<>()));
                })
                .build();
    }

    private Receive constantStrategyWaiting(Deque<StartEntities> workQueue) {
        return receiveBuilder()
                .match(StartEntities.class, workQueue::addLast)
                .match(Terminated.class, ignored -> getTimers().startSingleTimer(
                        ContinueAfterDelay.INSTANCE, ContinueAfterDelay.INSTANCE, delay))
                .match(ContinueAfterDelay.class, ignored -> {
                    if (workQueue.isEmpty()) {
                        getContext().become(constantStrategyIdle());
                    } else {
                        StartEntities next = workQueue.removeFirst();
                        start(next, true);
                        getContext().become(constantStrategyWaiting(workQueue));
                    }
                })
                .build();
    }

    private void start(StartEntities s, boolean isConstantStrategy) {
        getContext().watch(getContext().actorOf(
                RememberEntityStarter.props(region, s.shard(), s.shardId(), s.ids(), isConstantStrategy, settings)));
    }
}
