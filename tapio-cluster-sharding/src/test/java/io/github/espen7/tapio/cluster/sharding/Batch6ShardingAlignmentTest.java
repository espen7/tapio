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

import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.sharding.external.ClientTimeoutException;
import io.github.espen7.tapio.cluster.sharding.external.ExternalShardAllocation;
import io.github.espen7.tapio.cluster.sharding.external.ShardLocations;
import io.github.espen7.tapio.cluster.sharding.internal.EntityPassivationStrategy;
import io.github.espen7.tapio.cluster.sharding.protobuf.ClusterShardingMessageSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证第 6 批 {@code tapio-cluster-sharding} 与 Pekko {@code 2119e6719a} 的对齐修复。
 */
class Batch6ShardingAlignmentTest {

    static final class StatusStubActor extends AbstractActor {
        private final boolean registered;

        StatusStubActor(boolean registered) {
            this.registered = registered;
        }

        @Override
        public Receive createReceive() {
            return receiveBuilder()
                    .match(ShardRegion.GetShardRegionStatus.class, ignored ->
                            getSender().tell(new ShardRegion.ShardRegionStatus("orders", registered), getSelf()))
                    .build();
        }
    }

    @Test
    void referenceConfigAndSettingsMatchPekkoDefaults() {
        ActorSystem sys = ActorSystem.create("batch6-cfg-sys", ConfigFactory.parseString("""
                tapio {
                  actor.provider = "cluster"
                  remote.classic.netty.tcp {
                    hostname = "127.0.0.1"
                    port = 0
                  }
                }
                """));
        try {
            var cfg = sys.settings().config().getConfig("tapio.cluster.sharding");
            assertEquals(3, cfg.getInt("coordinator-state.write-majority-plus"));
            assertEquals(5, cfg.getInt("distributed-data.max-delta-elements"));
            assertTrue(cfg.getBoolean("distributed-data.prefer-oldest"));
            assertEquals("tapio.actor.internal-dispatcher", cfg.getString("use-dispatcher"));
            assertEquals(Duration.ofSeconds(5),
                    cfg.getDuration("external-shard-allocation-strategy.client-timeout"));

            ClusterSharding sharding = ClusterSharding.get(sys);
            assertThrows(IllegalStateException.class, () -> sharding.shardRegion("missing"));

            ClusterShardingSettings settings = ClusterShardingSettings.create(sys);
            assertInstanceOf(
                    ShardCoordinator.LeastShardAllocationStrategy.class,
                    sharding.defaultShardAllocationStrategy(settings));

            var idle = new EntityPassivationStrategy.Idle(Duration.ofMillis(40));
            assertEquals(Duration.ofMillis(20), idle.interval());

            assertInstanceOf(RuntimeException.class, new ClientTimeoutException("boom"));
        } finally {
            try {
                sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
            } catch (Exception ignored) {
            }
        }
    }

    @Test
    void healthCheckUsesShardRegionStatusAndSerializerRoundTripsNewMessages() throws Exception {
        ActorSystem sys = ActorSystem.create("batch6-hc-sys", ConfigFactory.parseString("""
                tapio {
                  actor.provider = "cluster"
                  remote.classic.netty.tcp {
                    hostname = "127.0.0.1"
                    port = 0
                  }
                }
                """));
        try {
            ActorRef notReady = sys.actorOf(Props.create(StatusStubActor.class, () -> new StatusStubActor(false)),
                    "stubNotReady");
            ActorRef ready = sys.actorOf(Props.create(StatusStubActor.class, () -> new StatusStubActor(true)),
                    "stubReady");
            var hcSettings = new ClusterShardingHealthCheckSettings(
                    Set.of("orders"), Duration.ofSeconds(1), Duration.ofSeconds(10));

            var hcFalse = new ClusterShardingHealthCheck(sys, hcSettings, name -> notReady);
            assertFalse(hcFalse.get().toCompletableFuture().get(3, TimeUnit.SECONDS));

            var hcTrue = new ClusterShardingHealthCheck(sys, hcSettings, name -> ready);
            assertTrue(hcTrue.get().toCompletableFuture().get(3, TimeUnit.SECONDS));

            var serializer = new ClusterShardingMessageSerializer((ExtendedActorSystem) sys);
            Object[] messages = {
                    Shard.GetShardStats.INSTANCE,
                    new ShardCoordinator.Internal.GracefulShutdownReq(ready),
                    new ShardCoordinator.Internal.RegionStopped(ready),
                    new ShardCoordinator.Internal.StopShards(Set.of("s1", "s2")),
                    Shard.GetCurrentShardState.INSTANCE,
                    new Shard.CurrentShardState("s1", Set.of("e1")),
                    new ShardRegion.ShardState("s1", Set.of("e1")),
                    new ShardRegion.CurrentShardRegionState(
                            Set.of(new ShardRegion.ShardState("s1", Set.of("e1"))),
                            Set.of("s2"))
            };
            for (Object msg : messages) {
                String manifest = serializer.manifest(msg);
                byte[] bytes = serializer.toBinary(msg);
                Object decoded = serializer.fromBinary(bytes, manifest);
                assertEquals(msg, decoded);
            }

            Cluster.get(sys).join(Cluster.get(sys).selfAddress());
            ShardLocations empty = ExternalShardAllocation.get(sys).clientFor("emptyType")
                    .getShardLocations().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(ShardLocations.EMPTY, empty);
        } finally {
            sys.terminate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }
}
