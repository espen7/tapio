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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * INTERNAL API：基于绝对/相对上限的新版最少分片分配与再平衡策略。
 */
@InternalApi
public class LeastShardAllocationStrategy extends AbstractLeastShardAllocationStrategy {

    private static final CompletionStage<Set<String>> EMPTY_REBALANCE_RESULT =
            CompletableFuture.completedFuture(Set.of());

    private final int absoluteLimit;
    private final double relativeLimit;

    /**
     * 使用单轮绝对与相对再平衡上限构造策略。
     *
     * @param absoluteLimit 单轮最多再平衡的分片数量上限
     * @param relativeLimit 单轮最多再平衡的分片占比上限
     */
    public LeastShardAllocationStrategy(int absoluteLimit, double relativeLimit) {
        this.absoluteLimit = absoluteLimit;
        this.relativeLimit = relativeLimit;
    }

    @Override
    public CompletionStage<Set<String>> rebalance(
            Map<ActorRef, List<String>> currentShardAllocations,
            Set<String> rebalanceInProgress) {
        if (!rebalanceInProgress.isEmpty()) {
            return EMPTY_REBALANCE_RESULT;
        }
        List<RegionEntry> sortedEntries = new ArrayList<>(regionEntriesFor(currentShardAllocations));
        sortedEntries.sort(SHARD_SUITABILITY_ORDERING);
        if (!isAGoodTimeToRebalance(sortedEntries)) {
            return EMPTY_REBALANCE_RESULT;
        }
        int numberOfShards = 0;
        for (RegionEntry entry : sortedEntries) {
            numberOfShards += entry.shardIds().size();
        }
        int numberOfRegions = sortedEntries.size();
        if (numberOfRegions == 0 || numberOfShards == 0) {
            return EMPTY_REBALANCE_RESULT;
        }
        int maxLimit = limit(numberOfShards);
        int optimalPerRegion = numberOfShards / numberOfRegions + (numberOfShards % numberOfRegions == 0 ? 0 : 1);

        Set<String> result1 = rebalancePhase1(maxLimit, optimalPerRegion, sortedEntries);
        if (!result1.isEmpty()) {
            return CompletableFuture.completedFuture(result1);
        }
        return rebalancePhase2(maxLimit, optimalPerRegion, sortedEntries);
    }

    private int limit(int numberOfShards) {
        return Math.max(1, Math.min((int) (relativeLimit * numberOfShards), absoluteLimit));
    }

    private Set<String> rebalancePhase1(int maxLimit, int optimalPerRegion, List<RegionEntry> sortedEntries) {
        List<String> selected = new ArrayList<>();
        for (RegionEntry entry : sortedEntries) {
            List<String> shardIds = entry.shardIds();
            if (shardIds.size() > optimalPerRegion) {
                selected.addAll(shardIds.subList(0, shardIds.size() - optimalPerRegion));
            }
        }
        return selected.isEmpty()
                ? Set.of()
                : Set.copyOf(selected.subList(0, Math.min(maxLimit, selected.size())));
    }

    private CompletionStage<Set<String>> rebalancePhase2(
            int maxLimit,
            int optimalPerRegion,
            List<RegionEntry> sortedEntries) {
        int countBelowOptimal = 0;
        for (RegionEntry entry : sortedEntries) {
            countBelowOptimal += Math.max(0, (optimalPerRegion - 1) - entry.shardIds().size());
        }
        if (countBelowOptimal == 0) {
            return EMPTY_REBALANCE_RESULT;
        }
        List<String> selected = new ArrayList<>();
        for (RegionEntry entry : sortedEntries) {
            if (entry.shardIds().size() >= optimalPerRegion && !entry.shardIds().isEmpty()) {
                selected.add(entry.shardIds().getFirst());
            }
        }
        int cap = Math.min(countBelowOptimal, maxLimit);
        return selected.isEmpty()
                ? EMPTY_REBALANCE_RESULT
                : CompletableFuture.completedFuture(Set.copyOf(selected.subList(0, Math.min(cap, selected.size()))));
    }

    @Override
    public String toString() {
        return "LeastShardAllocationStrategy(" + absoluteLimit + "," + relativeLimit + ")";
    }
}
