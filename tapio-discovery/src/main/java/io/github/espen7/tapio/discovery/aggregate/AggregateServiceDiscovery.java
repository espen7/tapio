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
package io.github.espen7.tapio.discovery.aggregate;

import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.discovery.Discovery;
import io.github.espen7.tapio.discovery.Lookup;
import io.github.espen7.tapio.discovery.ServiceDiscovery;
import io.github.espen7.tapio.event.Logging;
import io.github.espen7.tapio.event.LoggingAdapter;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

/**
 * INTERNAL API：按顺序聚合多个 {@link ServiceDiscovery} 实现，返回首个非空结果。
 */
@InternalApi
public final class AggregateServiceDiscovery extends ServiceDiscovery {

    private record NamedDelegate(String method, ServiceDiscovery discovery) {
    }

    private final LoggingAdapter log;
    private final Executor ec;
    private final List<NamedDelegate> delegates;

    public AggregateServiceDiscovery(ExtendedActorSystem system) {
        this.log = Logging.getLogger(system, getClass().getName(), getClass());
        this.ec = system.dispatchers().internalDispatcher();
        List<String> methods = system.settings().config().getStringList("tapio.discovery.aggregate.discovery-methods");
        if (methods.isEmpty()) {
            throw new IllegalArgumentException("requirement failed: At least one discovery method should be specified");
        }
        Discovery discovery = Discovery.get(system);
        this.delegates = methods.stream()
                .map(method -> new NamedDelegate(method, discovery.loadServiceDiscovery(method)))
                .toList();
    }

    @Override
    public CompletionStage<Resolved> lookup(Lookup lookup, Duration resolveTimeout) {
        return lookupSequential(0, lookup, resolveTimeout);
    }

    private CompletionStage<Resolved> lookupSequential(int index, Lookup lookup, Duration resolveTimeout) {
        NamedDelegate current = delegates.get(index);
        if (index == delegates.size() - 1) {
            log.debug("Looking up [{}] with [{}]", lookup, current.method());
            return current.discovery().lookup(lookup, resolveTimeout);
        }
        log.debug("Looking up [{}] with [{}]", lookup, current.method());
        return current.discovery().lookup(lookup, resolveTimeout).handleAsync((resolved, failure) -> {
            if (failure != null) {
                Throwable cause = failure instanceof java.util.concurrent.CompletionException && failure.getCause() != null
                        ? failure.getCause()
                        : failure;
                if (!io.github.espen7.tapio.util.NonFatal.apply(cause)) {
                    if (cause instanceof Error error) {
                        throw error;
                    }
                    io.github.espen7.tapio.actor.ActorCell.throwUnchecked(cause);
                }
                log.error(cause, "[{}] Service discovery failed. Trying next discovery method", current.method());
                return lookupSequential(index + 1, lookup, resolveTimeout);
            }
            if (resolved.addresses().isEmpty()) {
                log.debug("Method [{}] returned no ResolvedTargets, trying next", current.method());
                return lookupSequential(index + 1, lookup, resolveTimeout);
            }
            return CompletableFuture.completedFuture(resolved);
        }, ec).thenCompose(stage -> stage);
    }
}
