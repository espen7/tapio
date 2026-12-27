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
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Cluster;
import io.github.espen7.tapio.cluster.singleton.ClusterSingletonManagerSettings;
import io.github.espen7.tapio.coordination.lease.LeaseUsageSettings;

import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/**
 * {@link ClusterSharding} 扩展与 {@link ShardRegion}/{@link ShardCoordinator} 的配置项。
 */
public final class ClusterShardingSettings implements NoSerializationVerificationNeeded {

    /** 持久化模式常量（Tapio 当前不支持，仅保留常量用于显式校验拒绝）。 */
    public static final String StateStoreModePersistence = "persistence";
    /** 分布式数据（DData）状态存储模式常量。 */
    public static final String StateStoreModeDData = "ddata";

    /** INTERNAL API：DData 记住实体存储常量。 */
    @InternalApi
    public static final String RememberEntitiesStoreDData = "ddata";
    /** INTERNAL API：EventSourced 记住实体存储常量（Tapio 当前不支持）。 */
    @InternalApi
    public static final String RememberEntitiesStoreEventsourced = "eventsourced";

    /**
     * 分片调优参数。
     */
    public record TuningParameters(
            Duration coordinatorFailureBackoff,
            Duration retryInterval,
            int bufferSize,
            Duration handOffTimeout,
            Duration shardStartTimeout,
            Duration shardFailureBackoff,
            Duration entityRestartBackoff,
            Duration rebalanceInterval,
            int leastShardAllocationRebalanceThreshold,
            int leastShardAllocationMaxSimultaneousRebalance,
            Duration waitingForStateTimeout,
            Duration updatingStateTimeout,
            String entityRecoveryStrategy,
            Duration entityRecoveryConstantRateStrategyFrequency,
            int entityRecoveryConstantRateStrategyNumberOfEntities,
            int coordinatorStateWriteMajorityPlus,
            int coordinatorStateReadMajorityPlus,
            int leastShardAllocationAbsoluteLimit,
            double leastShardAllocationRelativeLimit) {

        /**
         * 校验并规范化调优参数。
         */
        public TuningParameters {
            Objects.requireNonNull(coordinatorFailureBackoff, "coordinatorFailureBackoff");
            Objects.requireNonNull(retryInterval, "retryInterval");
            Objects.requireNonNull(handOffTimeout, "handOffTimeout");
            Objects.requireNonNull(shardStartTimeout, "shardStartTimeout");
            Objects.requireNonNull(shardFailureBackoff, "shardFailureBackoff");
            Objects.requireNonNull(entityRestartBackoff, "entityRestartBackoff");
            Objects.requireNonNull(rebalanceInterval, "rebalanceInterval");
            Objects.requireNonNull(waitingForStateTimeout, "waitingForStateTimeout");
            Objects.requireNonNull(updatingStateTimeout, "updatingStateTimeout");
            Objects.requireNonNull(entityRecoveryStrategy, "entityRecoveryStrategy");
            Objects.requireNonNull(entityRecoveryConstantRateStrategyFrequency,
                    "entityRecoveryConstantRateStrategyFrequency");
            if (!"all".equals(entityRecoveryStrategy) && !"constant".equals(entityRecoveryStrategy)) {
                throw new IllegalArgumentException(
                        "Unknown 'entity-recovery-strategy' [" + entityRecoveryStrategy
                                + "], valid values are 'all' or 'constant'");
            }
            if (bufferSize <= 0) {
                throw new IllegalArgumentException("'buffer-size' must be greater than 0, was [" + bufferSize + "]");
            }
        }
    }

    private final Optional<String> role;
    private final boolean rememberEntities;
    private final String stateStoreMode;
    private final String rememberEntitiesStore;
    private final Duration passivateIdleEntityAfter;
    private final Duration shardRegionQueryTimeout;
    private final TuningParameters tuningParameters;
    private final boolean coordinatorSingletonOverrideRole;
    private final ClusterSingletonManagerSettings coordinatorSingletonSettings;
    private final Optional<LeaseUsageSettings> leaseSettings;

    /**
     * 构造 {@link ClusterShardingSettings}。
     */
    public ClusterShardingSettings(
            Optional<String> role,
            boolean rememberEntities,
            String stateStoreMode,
            String rememberEntitiesStore,
            Duration passivateIdleEntityAfter,
            TuningParameters tuningParameters,
            ClusterSingletonManagerSettings coordinatorSingletonSettings) {
        this(
                role,
                rememberEntities,
                stateStoreMode,
                rememberEntitiesStore,
                passivateIdleEntityAfter,
                Duration.ofSeconds(3),
                tuningParameters,
                true,
                coordinatorSingletonSettings,
                Optional.empty());
    }

    /**
     * 使用完整参数构造 {@link ClusterShardingSettings}。
     */
    public ClusterShardingSettings(
            Optional<String> role,
            boolean rememberEntities,
            String stateStoreMode,
            String rememberEntitiesStore,
            Duration passivateIdleEntityAfter,
            Duration shardRegionQueryTimeout,
            TuningParameters tuningParameters,
            boolean coordinatorSingletonOverrideRole,
            ClusterSingletonManagerSettings coordinatorSingletonSettings,
            Optional<LeaseUsageSettings> leaseSettings) {
        this.role = Objects.requireNonNull(role, "role");
        this.rememberEntities = rememberEntities;
        this.stateStoreMode = normalizeAndValidateStateStoreMode(stateStoreMode);
        this.rememberEntitiesStore = normalizeAndValidateRememberEntitiesStore(rememberEntitiesStore);
        this.passivateIdleEntityAfter = Objects.requireNonNull(passivateIdleEntityAfter, "passivateIdleEntityAfter");
        this.shardRegionQueryTimeout = Objects.requireNonNull(shardRegionQueryTimeout, "shardRegionQueryTimeout");
        this.tuningParameters = Objects.requireNonNull(tuningParameters, "tuningParameters");
        this.coordinatorSingletonOverrideRole = coordinatorSingletonOverrideRole;
        this.coordinatorSingletonSettings = Objects.requireNonNull(
                coordinatorSingletonSettings, "coordinatorSingletonSettings");
        this.leaseSettings = Objects.requireNonNull(leaseSettings, "leaseSettings");
    }

    private static String normalizeAndValidateStateStoreMode(String mode) {
        String lower = Objects.requireNonNull(mode, "stateStoreMode").toLowerCase(Locale.ROOT);
        if (StateStoreModePersistence.equals(lower)) {
            throw new IllegalArgumentException(
                    "state-store-mode = \"persistence\" is not supported in Tapio (tapio-persistence is excluded); use \"ddata\".");
        }
        if (!StateStoreModeDData.equals(lower)) {
            throw new IllegalArgumentException("Unknown state-store-mode [" + mode + "], expected \"ddata\".");
        }
        return lower;
    }

    private static String normalizeAndValidateRememberEntitiesStore(String store) {
        String lower = Objects.requireNonNull(store, "rememberEntitiesStore").toLowerCase(Locale.ROOT);
        if (RememberEntitiesStoreEventsourced.equals(lower)) {
            throw new IllegalArgumentException(
                    "remember-entities-store = \"eventsourced\" is not supported in Tapio; use \"ddata\".");
        }
        if (!RememberEntitiesStoreDData.equals(lower)) {
            throw new IllegalArgumentException("Unknown remember-entities-store [" + store + "], expected \"ddata\".");
        }
        return lower;
    }

    /**
     * 从 {@link ActorSystem} 默认配置 {@code tapio.cluster.sharding} 创建设置。
     *
     * @param system ActorSystem
     * @return {@link ClusterShardingSettings}
     */
    public static ClusterShardingSettings create(ActorSystem system) {
        Config shardingConfig = system.settings().config().getConfig("tapio.cluster.sharding");
        Config coordinatorSingletonConfig = shardingConfig.getConfig("coordinator-singleton");
        return create(shardingConfig, ClusterSingletonManagerSettings.create(coordinatorSingletonConfig));
    }

    /**
     * 从指定配置对象创建设置。
     *
     * @param config 分片配置节
     * @param coordinatorSingletonSettings 协调器单例设置
     * @return {@link ClusterShardingSettings}
     */
    public static ClusterShardingSettings create(
            Config config,
            ClusterSingletonManagerSettings coordinatorSingletonSettings) {
        String roleStr = config.getString("role");
        Optional<String> role = roleStr.isEmpty() ? Optional.empty() : Optional.of(roleStr);
        boolean rememberEntities = config.getBoolean("remember-entities");
        String stateStoreMode = config.getString("state-store-mode");
        String rememberEntitiesStore = config.getString("remember-entities-store");
        Duration passivateIdleAfter = parsePassivateIdle(config);
        Duration shardRegionQueryTimeout = config.getDuration("shard-region-query-timeout");
        boolean coordinatorSingletonOverrideRole = config.getBoolean("coordinator-singleton-role-override");

        int writeMajorityPlus = parseMajorityPlus(config, "coordinator-state.write-majority-plus");
        int readMajorityPlus = parseMajorityPlus(config, "coordinator-state.read-majority-plus");

        TuningParameters tuning = new TuningParameters(
                config.getDuration("coordinator-failure-backoff"),
                config.getDuration("retry-interval"),
                config.getInt("buffer-size"),
                config.getDuration("handoff-timeout"),
                config.getDuration("shard-start-timeout"),
                config.getDuration("shard-failure-backoff"),
                config.getDuration("entity-restart-backoff"),
                config.getDuration("rebalance-interval"),
                config.getInt("least-shard-allocation-strategy.rebalance-threshold"),
                config.getInt("least-shard-allocation-strategy.max-simultaneous-rebalance"),
                config.getDuration("waiting-for-state-timeout"),
                config.getDuration("updating-state-timeout"),
                config.getString("entity-recovery-strategy"),
                config.getDuration("entity-recovery-constant-rate-strategy.frequency"),
                config.getInt("entity-recovery-constant-rate-strategy.number-of-entities"),
                writeMajorityPlus,
                readMajorityPlus,
                config.getInt("least-shard-allocation-strategy.rebalance-absolute-limit"),
                config.getDouble("least-shard-allocation-strategy.rebalance-relative-limit"));

        String useLease = config.getString("use-lease");
        Optional<LeaseUsageSettings> lease = useLease.isEmpty()
                ? Optional.empty()
                : Optional.of(new LeaseUsageSettings(useLease, config.getDuration("lease-retry-interval")));

        return new ClusterShardingSettings(
                role,
                rememberEntities,
                stateStoreMode,
                rememberEntitiesStore,
                passivateIdleAfter,
                shardRegionQueryTimeout,
                tuning,
                coordinatorSingletonOverrideRole,
                coordinatorSingletonSettings,
                lease);
    }

    private static Duration parsePassivateIdle(Config config) {
        String raw = config.getString("passivate-idle-entity-after").trim().toLowerCase(Locale.ROOT);
        if ("off".equals(raw) || "false".equals(raw)) {
            return Duration.ZERO;
        }
        return config.getDuration("passivate-idle-entity-after");
    }

    private static int parseMajorityPlus(Config config, String path) {
        String raw = config.getString(path).trim().toLowerCase(Locale.ROOT);
        if ("all".equals(raw)) {
            return Integer.MAX_VALUE;
        }
        return config.getInt(path);
    }

    public Optional<String> role() {
        return role;
    }

    public boolean rememberEntities() {
        return rememberEntities;
    }

    public String stateStoreMode() {
        return stateStoreMode;
    }

    public String rememberEntitiesStore() {
        return rememberEntitiesStore;
    }

    public Duration passivateIdleEntityAfter() {
        return passivateIdleEntityAfter;
    }

    public Duration shardRegionQueryTimeout() {
        return shardRegionQueryTimeout;
    }

    public TuningParameters tuningParameters() {
        return tuningParameters;
    }

    public boolean coordinatorSingletonOverrideRole() {
        return coordinatorSingletonOverrideRole;
    }

    @InternalApi
    public boolean shouldHostShard(Cluster cluster) {
        return role.map(r -> cluster.selfMember().roles().contains(r)).orElse(true);
    }

    @InternalApi
    public boolean shouldHostCoordinator(Cluster cluster) {
        return coordinatorSingletonRole().map(r -> cluster.selfMember().roles().contains(r)).orElse(true);
    }

    @InternalApi
    public Optional<String> coordinatorSingletonRole() {
        return coordinatorSingletonOverrideRole ? role : coordinatorSingletonSettings.role();
    }

    public ClusterSingletonManagerSettings coordinatorSingletonSettings() {
        return coordinatorSingletonSettings;
    }

    public Optional<LeaseUsageSettings> leaseSettings() {
        return leaseSettings;
    }

    public Optional<LeaseUsageSettings> leaseUsageSettings() {
        return leaseSettings;
    }

    public ClusterShardingSettings withRole(String role) {
        Optional<String> r = (role == null || role.isEmpty()) ? Optional.empty() : Optional.of(role);
        return copy(r, rememberEntities, stateStoreMode, passivateIdleEntityAfter,
                shardRegionQueryTimeout, tuningParameters, coordinatorSingletonSettings, leaseSettings);
    }

    public ClusterShardingSettings withRole(Optional<String> role) {
        return copy(Objects.requireNonNull(role, "role"), rememberEntities, stateStoreMode, passivateIdleEntityAfter,
                shardRegionQueryTimeout, tuningParameters, coordinatorSingletonSettings, leaseSettings);
    }

    public ClusterShardingSettings withRememberEntities(boolean rememberEntities) {
        return copy(role, rememberEntities, stateStoreMode, passivateIdleEntityAfter,
                shardRegionQueryTimeout, tuningParameters, coordinatorSingletonSettings, leaseSettings);
    }

    public ClusterShardingSettings withPassivateIdleEntityAfter(Duration duration) {
        return copy(role, rememberEntities, stateStoreMode, duration,
                shardRegionQueryTimeout, tuningParameters, coordinatorSingletonSettings, leaseSettings);
    }

    public ClusterShardingSettings withShardRegionQueryTimeout(Duration duration) {
        return copy(role, rememberEntities, stateStoreMode, passivateIdleEntityAfter,
                duration, tuningParameters, coordinatorSingletonSettings, leaseSettings);
    }

    public ClusterShardingSettings withStateStoreMode(String stateStoreMode) {
        return copy(role, rememberEntities, stateStoreMode, passivateIdleEntityAfter,
                shardRegionQueryTimeout, tuningParameters, coordinatorSingletonSettings, leaseSettings);
    }

    /**
     * 配置分片使用的分布式租约参数；若自定义租约名称，需保证不同实体类型使用唯一名称。
     *
     * @param leaseSettings 租约使用设置
     * @return 更新后的 {@link ClusterShardingSettings}
     */
    public ClusterShardingSettings withLeaseSettings(LeaseUsageSettings leaseSettings) {
        return copy(role, rememberEntities, stateStoreMode, passivateIdleEntityAfter,
                shardRegionQueryTimeout, tuningParameters, coordinatorSingletonSettings,
                Optional.of(Objects.requireNonNull(leaseSettings, "leaseSettings")));
    }

    public ClusterShardingSettings withLeaseUsageSettings(LeaseUsageSettings leaseUsageSettings) {
        return withLeaseSettings(leaseUsageSettings);
    }

    public ClusterShardingSettings withCoordinatorSingletonSettings(
            ClusterSingletonManagerSettings coordinatorSingletonSettings) {
        return copy(role, rememberEntities, stateStoreMode, passivateIdleEntityAfter,
                shardRegionQueryTimeout, tuningParameters, coordinatorSingletonSettings, leaseSettings);
    }

    public ClusterShardingSettings withTuningParameters(TuningParameters tuningParameters) {
        return copy(role, rememberEntities, stateStoreMode, passivateIdleEntityAfter,
                shardRegionQueryTimeout, tuningParameters, coordinatorSingletonSettings, leaseSettings);
    }

    private ClusterShardingSettings copy(
            Optional<String> role,
            boolean rememberEntities,
            String stateStoreMode,
            Duration passivateIdleEntityAfter,
            Duration shardRegionQueryTimeout,
            TuningParameters tuningParameters,
            ClusterSingletonManagerSettings coordinatorSingletonSettings,
            Optional<LeaseUsageSettings> leaseSettings) {
        return new ClusterShardingSettings(
                role,
                rememberEntities,
                stateStoreMode,
                rememberEntitiesStore,
                passivateIdleEntityAfter,
                shardRegionQueryTimeout,
                tuningParameters,
                coordinatorSingletonOverrideRole,
                coordinatorSingletonSettings,
                leaseSettings);
    }
}
