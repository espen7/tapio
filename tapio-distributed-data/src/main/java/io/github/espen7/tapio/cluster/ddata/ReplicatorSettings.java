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
package io.github.espen7.tapio.cluster.ddata;

import com.typesafe.config.Config;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.Dispatchers;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

/**
 * {@link Replicator} 配置参数。
 */
public final class ReplicatorSettings {
    private final Set<String> roles;
    private final Duration gossipInterval;
    private final Duration notifySubscribersInterval;
    private final int maxDeltaElements;
    private final String dispatcher;
    private final Duration pruningInterval;
    private final Duration maxPruningDissemination;
    private final Duration pruningMarkerTimeToLive;
    private final boolean deltaCrdtEnabled;
    private final int maxDeltaSize;
    private final boolean preferOldest;
    private final OptionalInt logDataSizeExceeding;
    private final Map<String, Duration> expiryKeys;

    private ReplicatorSettings(
            Set<String> roles,
            Duration gossipInterval,
            Duration notifySubscribersInterval,
            int maxDeltaElements,
            String dispatcher,
            Duration pruningInterval,
            Duration maxPruningDissemination,
            Duration pruningMarkerTimeToLive,
            boolean deltaCrdtEnabled,
            int maxDeltaSize,
            boolean preferOldest,
            OptionalInt logDataSizeExceeding,
            Map<String, Duration> expiryKeys) {
        this.roles = Collections.unmodifiableSet(new HashSet<>(roles));
        this.gossipInterval = gossipInterval;
        this.notifySubscribersInterval = notifySubscribersInterval;
        this.maxDeltaElements = maxDeltaElements;
        this.dispatcher = dispatcher;
        this.pruningInterval = pruningInterval;
        this.maxPruningDissemination = maxPruningDissemination;
        this.pruningMarkerTimeToLive = pruningMarkerTimeToLive;
        this.deltaCrdtEnabled = deltaCrdtEnabled;
        this.maxDeltaSize = maxDeltaSize;
        this.preferOldest = preferOldest;
        this.logDataSizeExceeding = logDataSizeExceeding;
        this.expiryKeys = Collections.unmodifiableMap(new HashMap<>(expiryKeys));
    }

    /** 从系统配置 {@code tapio.cluster.distributed-data} 创建。 */
    public static ReplicatorSettings create(ActorSystem system) {
        return create(system.settings().config().getConfig("tapio.cluster.distributed-data"));
    }

    /** 从指定配置节创建。 */
    public static ReplicatorSettings create(Config config) {
        String dispatcher = config.getString("use-dispatcher");
        String pruningStr = config.getString("pruning-interval").toLowerCase(Locale.ROOT);
        Duration pruningInterval = ("off".equals(pruningStr) || "false".equals(pruningStr))
                ? Duration.ZERO
                : config.getDuration("pruning-interval");

        OptionalInt logDataSizeExceeding = "off".equals(config.getString("log-data-size-exceeding").toLowerCase(Locale.ROOT))
                ? OptionalInt.empty()
                : OptionalInt.of(config.getBytes("log-data-size-exceeding").intValue());

        String r = config.hasPath("role") ? config.getString("role") : "";
        Set<String> roles = (r == null || r.isEmpty()) ? Set.of() : Set.of(r);

        return new ReplicatorSettings(
                roles,
                config.getDuration("gossip-interval"),
                config.getDuration("notify-subscribers-interval"),
                config.getInt("max-delta-elements"),
                dispatcher,
                pruningInterval,
                config.getDuration("max-pruning-dissemination"),
                config.getDuration("pruning-marker-time-to-live"),
                config.getBoolean("delta-crdt.enabled"),
                config.getInt("delta-crdt.max-delta-size"),
                config.getBoolean("prefer-oldest"),
                logDataSizeExceeding,
                parseExpiry(config));
    }

    /** INTERNAL API：解析 {@code expire-keys-after-inactivity} 配置映射。 */
    @InternalApi
    public static Map<String, Duration> parseExpiry(Config config) {
        Config expiryConfig = config.getConfig("expire-keys-after-inactivity");
        Map<String, Duration> result = new HashMap<>();
        for (String key : expiryConfig.root().keySet()) {
            String quotedKey = "\"" + key + "\"";
            result.put(key, expiryConfig.getDuration(quotedKey));
        }
        return result;
    }

    /** INTERNAL API：返回命名策略对应的 Replicator Actor 名称。 */
    @InternalApi
    public static String name(ActorSystem system, Optional<String> role) {
        String base = system.settings().config().getString("tapio.cluster.distributed-data.name");
        return role.filter(r -> !r.isEmpty())
                .map(r -> r + Character.toUpperCase(base.charAt(0)) + base.substring(1))
                .orElse(base);
    }

    /** 返回单个角色（若配置了多个角色则返回其中一个，未配置则返回空字符串）。 */
    public String role() {
        return roles.isEmpty() ? "" : roles.iterator().next();
    }

    /** 返回 Replicator 限定的全部节点角色集合。 */
    public Set<String> roles() {
        return roles;
    }

    public Duration gossipInterval() {
        return gossipInterval;
    }

    public Duration notifySubscribersInterval() {
        return notifySubscribersInterval;
    }

    public int maxDeltaElements() {
        return maxDeltaElements;
    }

    public String dispatcher() {
        return dispatcher;
    }

    public Duration pruningInterval() {
        return pruningInterval;
    }

    public Duration maxPruningDissemination() {
        return maxPruningDissemination;
    }

    public Duration pruningMarkerTimeToLive() {
        return pruningMarkerTimeToLive;
    }

    public boolean deltaCrdtEnabled() {
        return deltaCrdtEnabled;
    }

    public int maxDeltaSize() {
        return maxDeltaSize;
    }

    public boolean preferOldest() {
        return preferOldest;
    }

    public OptionalInt logDataSizeExceeding() {
        return logDataSizeExceeding;
    }

    public Map<String, Duration> expiryKeys() {
        return expiryKeys;
    }

    public ReplicatorSettings withRole(String newRole) {
        Set<String> next = (newRole == null || newRole.isEmpty()) ? Set.of() : Set.of(newRole);
        return copyWithRoles(next);
    }

    public ReplicatorSettings withRoles(Set<String> newRoles) {
        Set<String> filtered = new HashSet<>();
        if (newRoles != null) {
            for (String r : newRoles) {
                if (r != null && !r.isEmpty()) {
                    filtered.add(r);
                }
            }
        }
        return copyWithRoles(filtered);
    }

    private ReplicatorSettings copyWithRoles(Set<String> newRoles) {
        return new ReplicatorSettings(
                newRoles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withGossipInterval(Duration newInterval) {
        return new ReplicatorSettings(
                roles,
                newInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withNotifySubscribersInterval(Duration newInterval) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                newInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withMaxDeltaElements(int newMaxDeltaElements) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                newMaxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withDispatcher(String newDispatcher) {
        String d = (newDispatcher == null || newDispatcher.isEmpty())
                ? Dispatchers.InternalDispatcherId
                : newDispatcher;
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                d,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withPruning(Duration newPruningInterval, Duration newMaxPruningDissemination) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                newPruningInterval,
                newMaxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withPruningMarkerTimeToLive(Duration newPruningMarkerTimeToLive) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                newPruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withDeltaCrdtEnabled(boolean enabled) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                enabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withMaxDeltaSize(int newMaxDeltaSize) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                newMaxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withPreferOldest(boolean newPreferOldest) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                newPreferOldest,
                logDataSizeExceeding,
                expiryKeys);
    }

    public ReplicatorSettings withLogDataSizeExceeding(int newLogDataSizeExceeding) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                OptionalInt.of(newLogDataSizeExceeding),
                expiryKeys);
    }

    public ReplicatorSettings withExpiryKeys(Map<String, Duration> newExpiryKeys) {
        return new ReplicatorSettings(
                roles,
                gossipInterval,
                notifySubscribersInterval,
                maxDeltaElements,
                dispatcher,
                pruningInterval,
                maxPruningDissemination,
                pruningMarkerTimeToLive,
                deltaCrdtEnabled,
                maxDeltaSize,
                preferOldest,
                logDataSizeExceeding,
                newExpiryKeys);
    }
}
