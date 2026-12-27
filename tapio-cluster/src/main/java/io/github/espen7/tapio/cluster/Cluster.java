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
import io.github.espen7.tapio.ConfigurationException;
import io.github.espen7.tapio.actor.AbstractExtensionId;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Extension;
import io.github.espen7.tapio.actor.ExtensionId;
import io.github.espen7.tapio.actor.ExtensionIdProvider;
import io.github.espen7.tapio.actor.PoisonPill;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.event.EventStream;
import io.github.espen7.tapio.pattern.Patterns;
import io.github.espen7.tapio.remote.AddressUidExtension;
import io.github.espen7.tapio.remote.DefaultFailureDetectorRegistry;
import io.github.espen7.tapio.remote.FailureDetector;
import io.github.espen7.tapio.remote.FailureDetectorRegistry;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tapio 集群扩展入口，提供集群成员管理、事件订阅、加入/离开/Down 等核心 API。
 */
public final class Cluster implements Extension {

    /**
     * {@link Cluster} 扩展 ID。
     */
    public static final ClusterExtension INSTANCE = new ClusterExtension();

    /**
     * 扩展提供者实现。
     */
    public static final class ClusterExtension extends AbstractExtensionId<Cluster> implements ExtensionIdProvider {
        private ClusterExtension() {
        }

        @Override
        public ExtensionId<Cluster> lookup() {
            return INSTANCE;
        }

        @Override
        public Cluster createExtension(ExtendedActorSystem system) {
            return new Cluster(system);
        }
    }

    /**
     * 获取给定 {@link ActorSystem} 的 {@link Cluster} 扩展实例。
     *
     * @param system ActorSystem
     * @return {@link Cluster} 实例
     */
    public static Cluster get(ActorSystem system) {
        return INSTANCE.apply(system);
    }

    private final ExtendedActorSystem system;
    private final ClusterSettings settings;
    private final UniqueAddress selfUniqueAddress;
    private final ClusterReadView readView;
    private final FailureDetectorRegistry<Address> failureDetector;
    private volatile DowningProvider downingProvider;
    private final ActorRef clusterDaemons;
    private final ActorRef clusterCore;
    private final AtomicBoolean terminating = new AtomicBoolean(false);

    private Cluster(ExtendedActorSystem system) {
        if (!(system.provider() instanceof ClusterActorRefProvider)) {
            throw new ConfigurationException(
                    "Cluster extension requires ClusterActorRefProvider (set tapio.actor.provider = cluster)");
        }
        this.system = system;
        this.settings = new ClusterSettings(system.settings().config(), system.settings().name());
        Address defaultAddr = system.provider().getDefaultAddress();
        long uid = AddressUidExtension.INSTANCE.get(system).longAddressUid();
        this.selfUniqueAddress = new UniqueAddress(defaultAddr, uid);
        this.readView = new ClusterReadView(selfUniqueAddress, settings.Roles, settings.AppVersion);
        this.failureDetector = new DefaultFailureDetectorRegistry<>(() -> {
            try {
                return system.dynamicAccess().createInstanceFor(
                        settings.FailureDetectorImplementationClass,
                        FailureDetector.class,
                        List.of(Map.entry(Config.class, settings.FailureDetectorConfig),
                                Map.entry(EventStream.class, system.eventStream())));
            } catch (Throwable t) {
                throw new ConfigurationException(
                        "Cannot instantiate FailureDetector [" + settings.FailureDetectorImplementationClass + "]", t);
            }
        });

        JoinConfigCompatChecker joinConfigCompatChecker = JoinConfigCompatChecker.load(system, settings);
        String dispatcher = (settings.UseDispatcher == null || settings.UseDispatcher.isEmpty())
                ? Deploy.NoDispatcherGiven
                : settings.UseDispatcher;
        this.clusterDaemons = system.systemActorOf(
                ClusterDaemon.props(this, joinConfigCompatChecker).withDispatcher(dispatcher),
                "cluster");
        try {
            Object ref = Patterns.ask(
                            clusterDaemons,
                            InternalClusterAction.GetClusterCoreRef.INSTANCE,
                            Duration.ofSeconds(10))
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            this.clusterCore = (ActorRef) ref;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while initializing ClusterCoreDaemon", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Failed to initialize ClusterCoreDaemon", e);
        }
        system.registerOnTermination(this::shutdown);
    }

    /** 返回集群配置。 */
    public ClusterSettings settings() {
        return settings;
    }

    /** 返回当前使用的 {@link DowningProvider}（延迟初始化）。 */
    public DowningProvider downingProvider() {
        DowningProvider current = this.downingProvider;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (this.downingProvider == null) {
                try {
                    this.downingProvider = system.dynamicAccess().createInstanceFor(
                            settings.DowningProviderClassName,
                            DowningProvider.class,
                            List.of(Map.entry(ActorSystem.class, system)));
                } catch (Throwable t) {
                    throw new ConfigurationException(
                            "Cannot instantiate DowningProvider [" + settings.DowningProviderClassName + "]", t);
                }
            }
            return this.downingProvider;
        }
    }

    /** 返回本节点唯一地址。 */
    public UniqueAddress selfUniqueAddress() {
        return selfUniqueAddress;
    }

    /** 返回本节点通信地址。 */
    public Address selfAddress() {
        return selfUniqueAddress.address();
    }

    /** 返回本节点角色集合。 */
    public Set<String> selfRoles() {
        return settings.Roles;
    }

    /** 返回本节点数据中心名称。 */
    public String selfDataCenter() {
        return settings.SelfDataCenter;
    }

    /** 返回本节点当前 {@link Member} 快照。 */
    public Member selfMember() {
        return readView.selfMember();
    }

    /** 返回当前集群状态快照。 */
    public ClusterEvent.CurrentClusterState state() {
        return readView.state();
    }

    /** INTERNAL API：返回集群只读视图。 */
    @InternalApi
    public ClusterReadView readView() {
        return readView;
    }

    /** 返回集群失效检测器注册表。 */
    public FailureDetectorRegistry<Address> failureDetector() {
        return failureDetector;
    }

    /** 判断集群扩展是否正在关闭。 */
    public boolean isTerminated() {
        return terminating.get();
    }

    /**
     * 订阅集群领域事件（默认使用 {@link ClusterEvent.SubscriptionInitialStateMode#InitialStateAsSnapshot}）。
     *
     * @param subscriber 订阅者 ActorRef
     * @param to 订阅的事件类型列表
     */
    public void subscribe(ActorRef subscriber, Class<?>... to) {
        subscribe(subscriber, ClusterEvent.SubscriptionInitialStateMode.InitialStateAsSnapshot, to);
    }

    /**
     * 订阅集群领域事件。
     *
     * @param subscriber 订阅者 ActorRef
     * @param initialStateMode 初始状态推送模式
     * @param to 订阅的事件类型列表
     */
    public void subscribe(
            ActorRef subscriber,
            ClusterEvent.SubscriptionInitialStateMode initialStateMode,
            Class<?>... to) {
        if (to == null || to.length == 0) {
            throw new IllegalArgumentException("At least one `ClusterDomainEvent` class is required");
        }
        for (Class<?> c : to) {
            if (c == null || !ClusterEvent.ClusterDomainEvent.class.isAssignableFrom(c)) {
                throw new IllegalArgumentException(
                        "Subscribe to `ClusterDomainEvent` or subclasses, was [" + c + "]");
            }
        }
        clusterCore.tell(new InternalClusterAction.Subscribe(subscriber, initialStateMode, Set.of(to)), ActorRef.noSender);
    }

    /**
     * 退订所有集群领域事件。
     *
     * @param subscriber 订阅者 ActorRef
     */
    public void unsubscribe(ActorRef subscriber) {
        clusterCore.tell(new InternalClusterAction.Unsubscribe(subscriber, Optional.empty()), ActorRef.noSender);
    }

    /**
     * 退订指定类型的集群领域事件。
     *
     * @param subscriber 订阅者 ActorRef
     * @param to 事件类型
     */
    public void unsubscribe(ActorRef subscriber, Class<?> to) {
        clusterCore.tell(new InternalClusterAction.Unsubscribe(subscriber, Optional.of(to)), ActorRef.noSender);
    }

    /**
     * 向指定节点发送当前集群状态快照。
     *
     * @param receiver 接收方 ActorRef
     */
    public void sendCurrentClusterState(ActorRef receiver) {
        clusterCore.tell(new InternalClusterAction.SendCurrentClusterState(receiver), ActorRef.noSender);
    }

    private Address fillLocal(Address address) {
        if (address.host() == null || address.port() == null) {
            if (selfAddress().system().equals(address.system())) {
                return selfAddress();
            }
            throw new IllegalArgumentException(
                    "Expected local address for system [" + selfAddress().system() + "] but got [" + address + "]");
        }
        return address;
    }

    /**
     * 加入指定地址所在的集群。
     *
     * @param address 目标集群节点地址
     */
    public void join(Address address) {
        clusterCore.tell(new ClusterUserAction.JoinTo(fillLocal(address)), ActorRef.noSender);
    }

    /**
     * 按种子节点列表加入集群。
     *
     * @param seedNodes 种子节点地址列表
     */
    public void joinSeedNodes(List<Address> seedNodes) {
        clusterCore.tell(
                new InternalClusterAction.JoinSeedNodes(seedNodes.stream().map(this::fillLocal).toList()),
                ActorRef.noSender);
    }

    /**
     * 请求将指定地址的节点优雅移出集群。
     *
     * @param address 目标节点地址
     */
    public void leave(Address address) {
        clusterCore.tell(new ClusterUserAction.Leave(fillLocal(address)), ActorRef.noSender);
    }

    /**
     * 将指定地址的节点标记为 {@link MemberStatus#Down}。
     *
     * @param address 目标节点地址
     */
    public void down(Address address) {
        clusterCore.tell(new ClusterUserAction.Down(fillLocal(address)), ActorRef.noSender);
    }

    /**
     * 触发全集群优雅关闭准备流程，将当前 Up 成员过渡为 {@link MemberStatus#PreparingForShutdown} 并收敛至 {@link MemberStatus#ReadyForShutdown}。
     */
    public void prepareForFullClusterShutdown() {
        clusterCore.tell(ClusterUserAction.PrepareForShutdown.INSTANCE, ActorRef.noSender);
    }

    /**
     * 注册本节点成为 {@link MemberStatus#Up} 时触发的一次性回调。
     *
     * @param callback 回调逻辑
     */
    public void registerOnMemberUp(Runnable callback) {
        clusterDaemons.tell(new InternalClusterAction.AddOnMemberUpListener(callback), ActorRef.noSender);
    }

    /**
     * 注册本节点成为 {@link MemberStatus#Removed}（或关闭）时触发的一次性回调。
     *
     * @param callback 回调逻辑
     */
    public void registerOnMemberRemoved(Runnable callback) {
        if (terminating.get()) {
            callback.run();
        } else {
            clusterDaemons.tell(new InternalClusterAction.AddOnMemberRemovedListener(callback), ActorRef.noSender);
        }
    }

    /**
     * 关闭本节点的集群扩展守护进程，停止集群心跳与 Gossip 交互。
     */
    public void shutdown() {
        if (terminating.compareAndSet(false, true)) {
            readView.close();
            system.stop(clusterDaemons);
        }
    }
}
