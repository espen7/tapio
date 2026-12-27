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
package io.github.espen7.tapio.cluster;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigException;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValue;
import com.typesafe.config.ConfigValueType;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.annotation.InternalApi;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 加入集群时的配置兼容性检查器抽象基类。
 */
public abstract class JoinConfigCompatChecker {

    /**
     * 返回当前检查器声明需要校验并跨节点传输的配置键列表。
     *
     * @return 必需的配置键列表
     */
    public abstract List<String> requiredKeys();

    /**
     * 执行配置兼容性校验。
     *
     * @param toCheck 待校验的对端配置子集
     * @param actualConfig 本节点完整实际配置
     * @return 校验结果（{@link Valid} 或 {@link Invalid}）
     */
    public abstract ConfigValidation check(Config toCheck, Config actualConfig);

    /**
     * 检查 {@code requiredKeys} 是否全部存在于 {@code toCheck} 中。
     *
     * @param requiredKeys 必需配置键
     * @param toCheck 待校验配置
     * @return 校验结果
     */
    public static ConfigValidation exists(List<String> requiredKeys, Config toCheck) {
        List<String> missing = new ArrayList<>();
        for (String key : requiredKeys) {
            try {
                if (!toCheck.hasPath(key) || toCheck.getValue(key).valueType() == ConfigValueType.OBJECT) {
                    missing.add(key + " is missing");
                }
            } catch (ConfigException.BadPath | ConfigException.NotResolved ignored) {
                missing.add(key + " is missing");
            }
        }
        return missing.isEmpty() ? Valid.INSTANCE : new Invalid(missing);
    }

    /**
     * 检查 {@code requiredKeys} 是否存在且与 {@code actualConfig} 中取值完全一致。
     *
     * @param requiredKeys 必需配置键
     * @param toCheck 待校验配置
     * @param actualConfig 实际基准配置
     * @return 校验结果
     */
    public static ConfigValidation fullMatch(List<String> requiredKeys, Config toCheck, Config actualConfig) {
        return exists(requiredKeys, toCheck).concat(checkEquality(requiredKeys, toCheck, actualConfig));
    }

    /**
     * INTERNAL API：检查给定键在两份配置中的取值是否一致。
     */
    @InternalApi
    public static ConfigValidation checkEquality(List<String> keys, Config toCheck, Config actualConfig) {
        List<String> incompatible = new ArrayList<>();
        for (String key : keys) {
            if (toCheck.hasPath(key)) {
                ConfigValue val = toCheck.getValue(key);
                if (!actualConfig.hasPath(key) || !actualConfig.getValue(key).equals(val)) {
                    incompatible.add(key + " is incompatible");
                }
            }
        }
        return incompatible.isEmpty() ? Valid.INSTANCE : new Invalid(incompatible);
    }

    /**
     * INTERNAL API：从完整配置中提取 {@code requiredKeys} 对应的非敏感配置子集，忽略非法或未解析路径。
     */
    @InternalApi
    public static Config filterRequiredKeys(
            List<String> requiredKeys, Config config, ClusterSettings clusterSettings) {
        Set<String> leafKeys = new LinkedHashSet<>();
        for (String key : requiredKeys) {
            try {
                if (config.hasPath(key)) {
                    if (config.getValue(key).valueType() == ConfigValueType.OBJECT) {
                        for (Map.Entry<String, ConfigValue> entry : config.withOnlyPath(key).entrySet()) {
                            leafKeys.add(entry.getKey());
                        }
                    } else {
                        leafKeys.add(key);
                    }
                }
            } catch (ConfigException.BadPath | ConfigException.NotResolved ignored) {
            }
        }
        List<String> nonSensitiveKeys = removeSensitiveKeys(List.copyOf(leafKeys), clusterSettings);
        return filterWithKeys(nonSensitiveKeys, config);
    }

    /**
     * INTERNAL API：从完整配置中提取指定键的子配置，避免泄露额外配置与敏感信息。
     */
    @InternalApi
    public static Config filterWithKeys(List<String> requiredKeys, Config config) {
        Map<String, ConfigValue> filtered = new HashMap<>();
        for (String key : requiredKeys) {
            try {
                if (config.hasPath(key)) {
                    ConfigValue value = config.getValue(key);
                    if (value.valueType() != ConfigValueType.OBJECT) {
                        filtered.put(key, value);
                    }
                }
            } catch (ConfigException.BadPath | ConfigException.NotResolved ignored) {
            }
        }
        return ConfigFactory.parseMap(filtered);
    }

    /**
     * INTERNAL API：按 {@code sensitive-config-paths} 过滤敏感配置键。
     */
    @InternalApi
    public static List<String> removeSensitiveKeys(List<String> requiredKeys, ClusterSettings clusterSettings) {
        List<String> allowed = new ArrayList<>(requiredKeys.size());
        for (String key : requiredKeys) {
            boolean sensitive = false;
            for (String prefix : clusterSettings.SensitiveConfigPaths) {
                if (key.startsWith(prefix)) {
                    sensitive = true;
                    break;
                }
            }
            if (!sensitive) {
                allowed.add(key);
            }
        }
        return allowed;
    }

    /**
     * INTERNAL API：提取配置中所有非敏感路径键名。
     */
    @InternalApi
    public static List<String> removeSensitiveKeys(Config config, ClusterSettings clusterSettings) {
        List<String> existingKeys = new ArrayList<>();
        for (Map.Entry<String, ConfigValue> e : config.entrySet()) {
            existingKeys.add(e.getKey());
        }
        return removeSensitiveKeys(existingKeys, clusterSettings);
    }

    /**
     * INTERNAL API：从配置加载并组合所有 {@link JoinConfigCompatChecker} 实现。
     */
    @InternalApi
    public static JoinConfigCompatChecker load(ExtendedActorSystem system, ClusterSettings clusterSettings) {
        List<JoinConfigCompatChecker> checkers = new ArrayList<>(clusterSettings.ConfigCompatCheckers.size());
        for (String fqcn : clusterSettings.ConfigCompatCheckers) {
            try {
                checkers.add(system.dynamicAccess().createInstanceFor(
                        fqcn, JoinConfigCompatChecker.class, List.of()));
            } catch (Throwable t) {
                throw new IllegalStateException("Failed to load JoinConfigCompatChecker [" + fqcn + "]", t);
            }
        }

        List<String> keys = new ArrayList<>();
        keys.add("tapio.version");
        for (JoinConfigCompatChecker c : checkers) {
            keys.addAll(c.requiredKeys());
        }
        List<String> combinedKeys = List.copyOf(keys);

        return new JoinConfigCompatChecker() {
            @Override
            public List<String> requiredKeys() {
                return combinedKeys;
            }

            @Override
            public ConfigValidation check(Config toValidate, Config clusterConfig) {
                ConfigValidation result = Valid.INSTANCE;
                for (JoinConfigCompatChecker c : checkers) {
                    result = result.concat(c.check(toValidate, clusterConfig));
                }
                return result;
            }
        };
    }
}
