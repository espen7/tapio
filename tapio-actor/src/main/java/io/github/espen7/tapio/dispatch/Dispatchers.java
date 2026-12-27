/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.espen7.tapio.dispatch;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValueType;
import io.github.espen7.tapio.ConfigurationException;
import io.github.espen7.tapio.annotation.DoNotInherit;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.ConfigKeys;
import io.github.espen7.tapio.event.LoggingAdapter;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 按配置 ID 查找或创建 MessageDispatcher。普通 Dispatcher 及其别名共享同一个实例，
 * PinnedDispatcher 及其别名则在每次查找时创建新实例。
 */
@DoNotInherit
public class Dispatchers {
    /** 默认 Dispatcher 的 ID，也是其完整配置路径。 */
    public static final String DefaultDispatcherId = ConfigKeys.ACTOR_DEFAULT_DISPATCHER;
    /** 默认阻塞 IO Dispatcher 的 ID，也是其完整配置路径。 */
    public static final String DefaultBlockingDispatcherId = ConfigKeys.ACTOR_DEFAULT_BLOCKING_IO_DISPATCHER;
    /** INTERNAL API：Tapio 内部 Dispatcher 的配置路径。 */
    @InternalApi
    public static final String InternalDispatcherId = ConfigKeys.ACTOR_INTERNAL_DISPATCHER;
    private static final int MaxDispatcherAliasDepth = 20;

    /**
     * INTERNAL API：按别名链解析 dispatcher 配置，未找到或类型非法时返回空配置。
     */
    @InternalApi
    static Config getConfig(Config config, String id) {
        return getConfig(config, id, 0);
    }

    @InternalApi
    static Config getConfig(Config config, String id, int depth) {
        if (depth > MaxDispatcherAliasDepth) {
            return ConfigFactory.empty("Didn't find dispatcher config after " + MaxDispatcherAliasDepth + " aliases");
        }
        if (config.hasPath(id)) {
            ConfigValueType valueType = config.getValue(id).valueType();
            if (valueType == ConfigValueType.STRING) {
                return getConfig(config, config.getString(id), depth + 1);
            }
            if (valueType == ConfigValueType.OBJECT) {
                return config.getConfig(id);
            }
            return ConfigFactory.empty("Expected either config or alias at [" + id + "] but found [" + valueType + "]");
        }
        return ConfigFactory.empty("Dispatcher [" + id + "] not configured");
    }

    private final ActorSystem.Settings settings;
    private final DispatcherPrerequisites prerequisites;
    private final LoggingAdapter logger;
    private final Config defaultDispatcherConfig;
    private final ConcurrentHashMap<String, MessageDispatcherConfigurator> dispatcherConfigurators =
            new ConcurrentHashMap<>();
    private final MessageDispatcher internalDispatcher;

    /**
     * 从 ActorSystem 当前组件创建 Dispatcher 注册表。
     *
     * @param settings 所属系统的有效配置
     * @param system 接收 dead-letter 事件并提供 Scheduler 的系统
     */
    public Dispatchers(ActorSystem.Settings settings, ActorSystem system) {
        this(settings, new DefaultDispatcherPrerequisites(
                ((io.github.espen7.tapio.actor.ExtendedActorSystem) system).threadFactory(), system.eventStream(),
                system.scheduler(), ((io.github.espen7.tapio.actor.ExtendedActorSystem) system).dynamicAccess(),
                settings, system.mailboxes(), Optional.empty()), system.log());
    }

    /**
     * 从显式运行时组件创建 Dispatcher 注册表。
     *
     * @param settings 系统设置
     * @param prerequisites Dispatcher 运行时组件
     * @param logger 注册表日志适配器
     */
    public Dispatchers(ActorSystem.Settings settings, DispatcherPrerequisites prerequisites, LoggingAdapter logger) {
        this.settings = settings;
        this.prerequisites = prerequisites;
        this.logger = logger;
        this.defaultDispatcherConfig = idConfig(DefaultDispatcherId)
                .withFallback(settings.config().getConfig(DefaultDispatcherId));
        this.internalDispatcher = lookup(InternalDispatcherId);
    }

    /**
     * 返回供 Pekko 内部 Actor 和任务使用的 Dispatcher。
     *
     * @return 此 ActorSystem 唯一的 internal Dispatcher
     */
    @InternalApi
    public MessageDispatcher internalDispatcher() {
        return internalDispatcher;
    }

    /**
     * 返回此系统唯一的默认 Dispatcher。
     *
     * @return 默认 Dispatcher
     * @throws ConfigurationException 当默认 Dispatcher 的类型不受支持时
     */
    /** 返回此系统 Dispatchers 使用的 {@link DispatcherPrerequisites}。 */
    public DispatcherPrerequisites prerequisites() {
        return prerequisites;
    }

    public MessageDispatcher defaultGlobalDispatcher() {
        return lookup(DefaultDispatcherId);
    }

    /**
     * 查找 Dispatcher。配置值可以是配置段，也可以是指向另一个 ID 的字符串。
     * 注册表缓存 configurator；普通 Dispatcher 复用实例，PinnedDispatcher 每次查找创建新实例。
     *
     * @param id 配置路径或已配置的别名
     * @return 此 ID 对应的 Dispatcher
     * @throws ConfigurationException 当配置缺失、别名超过深度限制或类型不受支持时
     * @throws com.typesafe.config.ConfigException 当 Dispatcher 参数无效时
     */
    public MessageDispatcher lookup(String id) {
        return lookupConfigurator(id, 0).dispatcher();
    }

    /**
     * 返回指定 Dispatcher 的有效配置，包含合并后的 mailbox 相关键。
     *
     * @param id 配置路径或别名
     * @return 合并后的有效配置
     */
    public Config config(String id) {
        Config appConfig = settings.config();
        if (!appConfig.hasPath(id)) throw new ConfigurationException("Dispatcher [" + id + "] not configured");
        String simpleName = id.substring(id.lastIndexOf('.') + 1);
        return idConfig(id)
                .withFallback(appConfig.getConfig(id))
                .withFallback(ConfigFactory.parseMap(Map.of("name", simpleName)))
                .withFallback(defaultDispatcherConfig);
    }

    /**
     * 检查指定 ID 是否已缓存或存在配置项。
     *
     * @param id 配置路径或别名
     * @return 找到 ID 时为 {@code true}。配置内容在 {@link #lookup(String)} 时校验
     */
    public boolean hasDispatcher(String id) {
        return dispatcherConfigurators.containsKey(id) || settings.config().hasPath(id);
    }

    /**
     * 以编程方式注册指定 ID 的 {@link MessageDispatcherConfigurator}；若已存在则不覆盖并返回 {@code false}。
     *
     * @param id dispatcher id
     * @param configurator 调度器配置器
     * @return 注册成功返回 {@code true}
     */
    public boolean registerConfigurator(String id, MessageDispatcherConfigurator configurator) {
        return dispatcherConfigurators.putIfAbsent(id, configurator) == null;
    }

    private MessageDispatcherConfigurator lookupConfigurator(String id, int depth) {
        if (depth > MaxDispatcherAliasDepth) {
            throw new ConfigurationException(
                    "Didn't find a concrete dispatcher config after following " + MaxDispatcherAliasDepth
                            + ", is there a loop in your config? last looked for id was " + id);
        }
        MessageDispatcherConfigurator existing = dispatcherConfigurators.get(id);
        if (existing != null) return existing;

        Config config = settings.config();
        if (!config.hasPath(id)) throw new ConfigurationException("Dispatcher [" + id + "] not configured");
        var valueAtPath = config.getValue(id);
        MessageDispatcherConfigurator newConfigurator = switch (valueAtPath.valueType()) {
            case STRING -> {
                String actualId = (String) valueAtPath.unwrapped();
                logger.debug("Dispatcher id [{}] is an alias, actual dispatcher will be [{}]", id, actualId);
                yield lookupConfigurator(actualId, depth + 1);
            }
            case OBJECT -> configuratorFrom(config(id, config.getConfig(id)));
            default -> throw new ConfigurationException(
                    "Expected either a dispatcher config or an alias at [" + id + "] but found ["
                            + valueAtPath.valueType() + "]");
        };

        existing = dispatcherConfigurators.putIfAbsent(id, newConfigurator);
        return existing == null ? newConfigurator : existing;
    }

    private Config config(String id, Config appConfig) {
        String simpleName = id.substring(id.lastIndexOf('.') + 1);
        return idConfig(id)
                .withFallback(appConfig)
                .withFallback(ConfigFactory.parseMap(Map.of("name", simpleName)))
                .withFallback(defaultDispatcherConfig);
    }

    private static Config idConfig(String id) {
        return ConfigFactory.parseMap(Map.of("id", id));
    }

    /**
     * INTERNAL API：从配置直接创建 Dispatcher。
     *
     * @param cfg 包含 {@code id} 与 {@code type} 的配置
     * @return 对应的 {@link MessageDispatcher}
     */
    @InternalApi
    public MessageDispatcher from(Config cfg) {
        return configuratorFrom(cfg).dispatcher();
    }

    private MessageDispatcherConfigurator configuratorFrom(Config config) {
        if (!config.hasPath("id")) {
            throw new ConfigurationException("Missing dispatcher 'id' property in config: " + config.root().render());
        }
        String type = config.getString("type");
        if ("Dispatcher".equals(type)) return new DispatcherConfigurator(config, prerequisites);
        if ("PinnedDispatcher".equals(type)) return new PinnedDispatcherConfigurator(config, prerequisites);
        try {
            return prerequisites.dynamicAccess().createInstanceFor(
                    type,
                    MessageDispatcherConfigurator.class,
                    java.util.List.<Map.Entry<Class<?>, Object>>of(
                            Map.entry(Config.class, config),
                            Map.entry(DispatcherPrerequisites.class, prerequisites)));
        } catch (Throwable failure) {
            throw new ConfigurationException(
                    String.format(
                            "Cannot instantiate MessageDispatcherConfigurator type [%s], defined in [%s], "
                                    + "make sure it has constructor with [com.typesafe.config.Config] and "
                                    + "[%s] parameters",
                            type, config.getString("id"), DispatcherPrerequisites.class.getName()),
                    failure);
        }
    }
}
