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

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证同步至 Pekko {@code 2119e6719a} 的 {@code tapio-cluster-sharding} 关键行为修复。
 */
class ShardingBaseline2119AlignmentTest {

    @Test
    void tuningParametersRejectsNonPositiveBufferSize() {
        assertThrows(IllegalArgumentException.class, () -> new ClusterShardingSettings.TuningParameters(
                Duration.ofSeconds(1),
                Duration.ofSeconds(1),
                0,
                Duration.ofSeconds(10),
                Duration.ofSeconds(10),
                Duration.ofSeconds(10),
                Duration.ofSeconds(10),
                Duration.ofSeconds(10),
                1,
                1,
                Duration.ofSeconds(2),
                Duration.ofSeconds(5),
                "all",
                Duration.ofMillis(100),
                5,
                5,
                5,
                0,
                0.1));
    }

    @Test
    void parsePassivationStopTimeoutRejectsZeroAndNegativeButAllowsOffAndNone() {
        Config zero = ConfigFactory.parseString("p = 0 s");
        Config neg = ConfigFactory.parseString("p = -1 s");
        Config off = ConfigFactory.parseString("p = off");
        Config none = ConfigFactory.parseString("p = none");
        Config pos = ConfigFactory.parseString("p = 5 s");

        assertThrows(IllegalArgumentException.class, () -> Shard.parsePassivationStopTimeout(zero, "p"));
        assertThrows(IllegalArgumentException.class, () -> Shard.parsePassivationStopTimeout(neg, "p"));
        assertTrue(Shard.parsePassivationStopTimeout(off, "p").isEmpty());
        assertTrue(Shard.parsePassivationStopTimeout(none, "p").isEmpty());
        assertEquals(Optional.of(Duration.ofSeconds(5)), Shard.parsePassivationStopTimeout(pos, "p"));
    }
}
