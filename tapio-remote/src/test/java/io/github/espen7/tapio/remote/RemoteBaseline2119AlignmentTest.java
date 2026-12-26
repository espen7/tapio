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
package io.github.espen7.tapio.remote;

import io.github.espen7.tapio.actor.Address;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证同步至 Pekko {@code 2119e6719a} 的 {@code tapio-remote} 关键行为修复。
 */
class RemoteBaseline2119AlignmentTest {

    @Test
    void endpointRegistryKeepsExplicitQuarantineAndStaleUidSeparate() {
        EndpointManager.EndpointRegistry registry = new EndpointManager.EndpointRegistry();
        Address peer = new Address("tapio", "sys", "127.0.0.1", 2551);

        registry.registerStaleUid(peer, 100L, Duration.ofSeconds(10));
        assertTrue(registry.isStaleUid(peer, 100L));
        assertFalse(registry.isQuarantined(peer, 100L));

        registry.markAsQuarantined(peer, 100L, Duration.ofSeconds(10));
        assertTrue(registry.isQuarantined(peer, 100L));
        assertFalse(registry.isStaleUid(peer, 100L));

        registry.registerStaleUid(peer, 200L, Duration.ofNanos(1));
        registry.prune();
        assertFalse(registry.isStaleUid(peer, 200L));
        assertTrue(registry.isQuarantined(peer, 100L));
    }
}
