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
package io.github.espen7.tapio.cluster.singleton;

import io.github.espen7.tapio.Done;
import io.github.espen7.tapio.actor.AbstractExtensionId;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Extension;
import io.github.espen7.tapio.actor.ExtensionId;
import io.github.espen7.tapio.actor.ExtensionIdProvider;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.coordination.lease.Lease;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

/**
 * INTERNAL API：系统级跟踪每个 {@link Lease} 实例（按引用身份）尚未完成的异步释放操作。
 */
@InternalApi
final class PendingLeaseReleases extends AbstractExtensionId<PendingLeaseReleases.Holder>
        implements ExtensionIdProvider {

    static final PendingLeaseReleases INSTANCE = new PendingLeaseReleases();

    private PendingLeaseReleases() {
    }

    @Override
    public ExtensionId<Holder> lookup() {
        return INSTANCE;
    }

    @Override
    public Holder createExtension(ExtendedActorSystem system) {
        return new Holder();
    }

    private static final class LeaseInstance {
        private final Lease lease;

        private LeaseInstance(Lease lease) {
            this.lease = lease;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof LeaseInstance that && this.lease == that.lease;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(lease);
        }
    }

    static final class Holder implements Extension {
        private final ConcurrentHashMap<LeaseInstance, CompletableFuture<Done>> pending = new ConcurrentHashMap<>();

        void register(Lease lease, CompletionStage<Done> release) {
            CompletableFuture<Done> future = release.toCompletableFuture();
            if (future.isDone()) {
                return;
            }
            LeaseInstance key = new LeaseInstance(lease);
            CompletableFuture<Done> combined = pending.compute(key, (k, previous) -> {
                CompletableFuture<Done> safe = future.handle((ignored, err) -> Done.done());
                return previous == null ? safe : previous.thenCompose(ignored -> safe);
            });
            combined.whenComplete((ignored, err) -> pending.remove(key, combined));
        }

        CompletableFuture<Done> completed(Lease lease) {
            CompletableFuture<Done> p = pending.get(new LeaseInstance(lease));
            return p == null ? CompletableFuture.completedFuture(Done.done()) : p;
        }
    }
}
