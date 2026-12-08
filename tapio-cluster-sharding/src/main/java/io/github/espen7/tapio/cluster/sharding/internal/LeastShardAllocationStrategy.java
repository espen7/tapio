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

import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.annotation.InternalApi;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * INTERNAL API：最少分片分配与再平衡策略。
 */
@InternalApi
public class LeastShardAllocationStrategy extends AbstractLeastShardAllocationStrategy {

    private static final CompletionStage<Set<String>> EMPTY_REBALANCE_RESULT =
            CompletableFuture.completedFuture(Set.of());

    private final int absoluteLimit;
    private final double relativeLimit;
    private final int rebalanceThreshold;
    private final int maxSimultaneousRebalance;

    /**
     * 使用绝对/相对上限构造策略。
     */
    public LeastShardAllocationStrategy(int absoluteLimit, double relativeLimit) {
        this(absoluteLimit, relativeLimit, 1, 3);
    }

    /**
     * 使用显式阈值构造策略。
     */
    public LeastShardAllocationStrategy(
            int absoluteLimit,
            double relativeLimit,
            int rebalanceThreshold,
            int maxSimultaneousRebalance) {
        this.absoluteLimit = absoluteLimit;
        this.relativeLimit = relativeLimit;
        this.rebalanceThreshold = Math.max(1, rebalanceThreshold);
        this.maxSimultaneousRebalance = Math.max(1, maxSimultaneousRebalance);
    }

    @Override
    public CompletionStage<Set<String>> rebalance(
            Map<ActorRef, List<String>> currentShardAllocations,
            Set<String> rebalanceInProgress) {
        if (!rebalanceInProgress.isEmpty() || currentShardAllocations.size() <= 1) {
            return EMPTY_REBALANCE_RESULT;
        }
        List<RegionEntry> regionEntries = regionEntriesFor(currentShardAllocations);
        if (!isAGoodTimeToRebalance(regionEntries)) {
            return EMPTY_REBALANCE_RESULT;
        }
        List<RegionEntry> sortedEntries = new ArrayList<>(regionEntries);
        sortedEntries.sort(SHARD_SUITABILITY_ORDERING);

        int numberOfShards = 0;
        int activeRegions = 0;
        for (RegionEntry entry : sortedEntries) {
            numberOfShards += entry.shardIds().size();
            if (!LEAVING_CLUSTER_STATUSES.contains(entry.member().status())) {
                activeRegions++;
            }
        }
        if (activeRegions == 0 || numberOfShards == 0) {
            return EMPTY_REBALANCE_RESULT;
        }

        int maxLimit = limit(numberOfShards);
        int optimalPerRegion = numberOfShards / activeRegions + (numberOfShards % activeRegions == 0 ? 0 : 1);

        Set<String> result1 = rebalancePhase1(maxLimit, optimalPerRegion, sortedEntries);
        if (!result1.isEmpty()) {
            return CompletableFuture.completedFuture(result1);
        }
        return CompletableFuture.completedFuture(rebalancePhase2(maxLimit, optimalPerRegion, sortedEntries));
    }

    private int limit(int numberOfShards) {
        if (absoluteLimit > 0) {
            return Math.max(1, Math.min((int) (relativeLimit * numberOfShards), absoluteLimit));
        }
        return maxSimultaneousRebalance;
    }

    private Set<String> rebalancePhase1(int maxLimit, int optimalPerRegion, List<RegionEntry> sortedEntries) {
        List<String> selected = new ArrayList<>();
        for (RegionEntry entry : sortedEntries) {
            List<String> shardIds = entry.shardIds();
            if (LEAVING_CLUSTER_STATUSES.contains(entry.member().status())) {
                selected.addAll(shardIds);
            } else if (shardIds.size() > optimalPerRegion) {
                selected.addAll(shardIds.subList(0, shardIds.size() - optimalPerRegion));
            }
        }
        return selected.isEmpty()
                ? Set.of()
                : Set.copyOf(selected.subList(0, Math.min(maxLimit, selected.size())));
    }

    private Set<String> rebalancePhase2(int maxLimit, int optimalPerRegion, List<RegionEntry> sortedEntries) {
        int countBelowOptimal = 0;
        for (RegionEntry entry : sortedEntries) {
            if (!LEAVING_CLUSTER_STATUSES.contains(entry.member().status())) {
                countBelowOptimal += Math.max(0, (optimalPerRegion - 1) - entry.shardIds().size());
            }
        }
        int threshold = absoluteLimit > 0 ? 1 : rebalanceThreshold;
        if (countBelowOptimal == 0 || (threshold > 1 && countBelowOptimal < threshold)) {
            return Set.of();
        }
        List<String> selected = new ArrayList<>();
        for (RegionEntry entry : sortedEntries) {
            if (!LEAVING_CLUSTER_STATUSES.contains(entry.member().status())
                    && entry.shardIds().size() >= optimalPerRegion
                    && !entry.shardIds().isEmpty()) {
                selected.add(entry.shardIds().getFirst());
            }
        }
        int cap = Math.min(countBelowOptimal, maxLimit);
        return selected.isEmpty()
                ? Set.of()
                : Set.copyOf(selected.subList(0, Math.min(cap, selected.size())));
    }
}
