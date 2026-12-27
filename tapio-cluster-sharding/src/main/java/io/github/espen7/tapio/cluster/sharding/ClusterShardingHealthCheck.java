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
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.MemberStatus;
import io.github.espen7.tapio.event.Logging;
import io.github.espen7.tapio.event.LoggingAdapter;
import io.github.espen7.tapio.pattern.AskTimeoutException;
import io.github.espen7.tapio.pattern.Patterns;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * 集群分片健康检查，验证已配置的 {@link ShardRegion} 是否已成功向协调器注册。
 */
public final class ClusterShardingHealthCheck implements Supplier<CompletionStage<Boolean>> {

    private static final CompletableFuture<Boolean> SUCCESS = CompletableFuture.completedFuture(true);

    private final ActorSystem system;
    private final LoggingAdapter log;
    private final ClusterShardingHealthCheckSettings settings;
    private final Function<String, ActorRef> shardRegionProvider;

    private volatile boolean registered = false;
    private volatile long startedTimestamp = 0L;

    public ClusterShardingHealthCheck(ActorSystem system) {
        this(
                system,
                ClusterShardingHealthCheckSettings.create(
                        system.settings().config().getConfig("tapio.cluster.sharding.healthcheck")),
                name -> ClusterSharding.get(system).shardRegion(name));
    }

    ClusterShardingHealthCheck(
            ActorSystem system,
            ClusterShardingHealthCheckSettings settings,
            Function<String, ActorRef> shardRegionProvider) {
        this.system = system;
        this.log = Logging.getLogger(system, ClusterShardingHealthCheck.class.getName(),
                ClusterShardingHealthCheck.class);
        this.settings = settings;
        this.shardRegionProvider = shardRegionProvider;
    }

    private boolean isMemberUp() {
        MemberStatus memberStatus = Cluster.get(system).selfMember().status();
        return memberStatus != MemberStatus.Joining && memberStatus != MemberStatus.Removed;
    }

    @Override
    public CompletionStage<Boolean> get() {
        if (settings.names().isEmpty() || registered) {
            return SUCCESS;
        }
        if (startedTimestamp != 0L
                && System.currentTimeMillis() > startedTimestamp + settings.disabledAfter().toMillis()) {
            return SUCCESS;
        }
        if (startedTimestamp == 0L && isMemberUp()) {
            startedTimestamp = System.currentTimeMillis();
        }
        List<CompletableFuture<ShardRegion.ShardRegionStatus>> checks = new ArrayList<>();
        for (String name : settings.names()) {
            ActorRef region = shardRegionProvider.apply(name);
            CompletableFuture<ShardRegion.ShardRegionStatus> f = Patterns
                    .ask(region, ShardRegion.GetShardRegionStatus.INSTANCE, settings.timeout())
                    .toCompletableFuture()
                    .thenApply(resp -> (ShardRegion.ShardRegionStatus) resp);
            checks.add(f);
        }
        return CompletableFuture.allOf(checks.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> {
                    List<ShardRegion.ShardRegionStatus> allResponses = checks.stream()
                            .map(CompletableFuture::join)
                            .toList();
                    boolean allRegistered = allResponses.stream()
                            .allMatch(ShardRegion.ShardRegionStatus::registeredWithCoordinator);
                    if (!allRegistered && log.isInfoEnabled()) {
                        String pending = allResponses.stream()
                                .filter(r -> !r.registeredWithCoordinator())
                                .map(ShardRegion.ShardRegionStatus::typeName)
                                .collect(Collectors.joining(","));
                        log.info(
                                "Not all shard regions have registered with coordinator. Still to register: [{}]",
                                pending);
                    }
                    if (allRegistered) {
                        registered = true;
                    }
                    return allRegistered;
                })
                .exceptionally(err -> {
                    Throwable cause = err instanceof CompletionException ce ? ce.getCause() : err;
                    if (cause instanceof AskTimeoutException) {
                        if (log.isDebugEnabled()) {
                            log.debug(
                                    "Shard regions [{}] did not respond in time. Failing health check.",
                                    String.join(",", settings.names()));
                        }
                        return false;
                    }
                    if (err instanceof RuntimeException re) {
                        throw re;
                    }
                    throw new CompletionException(cause);
                });
    }
}
