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
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.DeadLetterSuppression;
import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;
import io.github.espen7.tapio.annotation.InternalApi;

import java.io.Serial;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：集群内部节点通信、定时驱动与事件订阅控制消息。
 */
@InternalApi
public final class InternalClusterAction {
    private InternalClusterAction() {
    }

    /** 节点加入集群请求。 */
    public record Join(UniqueAddress node, Set<String> roles, String appVersion) implements ClusterMessage {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 对 {@link Join} 的欢迎响应，携带当前集群 {@link Gossip} 状态。 */
    public record Welcome(UniqueAddress from, Gossip gossip) implements ClusterMessage {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 发起加入种子节点列表流程。 */
    public record JoinSeedNodes(List<Address> seedNodes) {
    }

    /** 种子节点探测流程单步触发消息。 */
    public static final class JoinSeedNode implements DeadLetterSuppression {
        public static final JoinSeedNode INSTANCE = new JoinSeedNode();

        private JoinSeedNode() {
        }
    }

    /** 配置兼容性检查反馈类型。 */
    public sealed interface ConfigCheck
            permits UncheckedConfig, IncompatibleConfig, ConfigCheckUnsupportedByJoiningNode, CompatibleConfig {
    }

    /** 未校验配置单例。 */
    public static final class UncheckedConfig implements ConfigCheck {
        public static final UncheckedConfig INSTANCE = new UncheckedConfig();

        private UncheckedConfig() {
        }
    }

    /** 不兼容配置单例。 */
    public static final class IncompatibleConfig implements ConfigCheck {
        public static final IncompatibleConfig INSTANCE = new IncompatibleConfig();

        private IncompatibleConfig() {
        }
    }

    /** 加入节点不支持配置校验单例。 */
    public static final class ConfigCheckUnsupportedByJoiningNode implements ConfigCheck {
        public static final ConfigCheckUnsupportedByJoiningNode INSTANCE =
                new ConfigCheckUnsupportedByJoiningNode();

        private ConfigCheckUnsupportedByJoiningNode() {
        }
    }

    /** 兼容配置响应，携带集群侧配置子集。 */
    public record CompatibleConfig(Config clusterConfig) implements ConfigCheck {
    }

    /** 种子节点初始化探测请求，携带加入节点待检查的配置子集。 */
    public record InitJoin(Config configOfJoiningNode) implements ClusterMessage, DeadLetterSuppression {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 种子节点初始化探测确认响应。 */
    public record InitJoinAck(Address address, ConfigCheck configCheck)
            implements ClusterMessage, DeadLetterSuppression {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 种子节点未初始化时的探测拒绝响应。 */
    public record InitJoinNack(Address address) implements ClusterMessage, DeadLetterSuppression {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 确认节点已完成退出任务通知。 */
    public record ExitingConfirmed(UniqueAddress node) implements ClusterMessage, DeadLetterSuppression {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** Gossip 状态摘要消息。 */
    public record GossipStatus(UniqueAddress from, VectorClock version, byte[] seenDigest)
            implements ClusterMessage, DeadLetterSuppression {
        @Serial
        private static final long serialVersionUID = 1L;

        public GossipStatus {
            seenDigest = seenDigest == null ? new byte[0] : seenDigest.clone();
        }

        @Override
        public byte[] seenDigest() {
            return seenDigest.clone();
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof GossipStatus other
                    && Objects.equals(from, other.from)
                    && Objects.equals(version, other.version)
                    && Arrays.equals(seenDigest, other.seenDigest);
        }

        @Override
        public int hashCode() {
            int result = Objects.hash(from, version);
            result = 31 * result + Arrays.hashCode(seenDigest);
            return result;
        }
    }

    /** Gossip 完整状态信封消息。 */
    public record GossipEnvelope(UniqueAddress from, UniqueAddress to, Gossip gossip)
            implements ClusterMessage, DeadLetterSuppression {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /** 集群周期性定时触发消息标记接口。 */
    public sealed interface Tick
            permits GossipTick, GossipSpeedupTick, ReapUnreachableTick, LeaderActionsTick, PublishStatsTick {
    }

    public static final class GossipTick implements Tick {
        public static final GossipTick INSTANCE = new GossipTick();

        private GossipTick() {
        }
    }

    public static final class GossipSpeedupTick implements Tick {
        public static final GossipSpeedupTick INSTANCE = new GossipSpeedupTick();

        private GossipSpeedupTick() {
        }
    }

    public static final class ReapUnreachableTick implements Tick {
        public static final ReapUnreachableTick INSTANCE = new ReapUnreachableTick();

        private ReapUnreachableTick() {
        }
    }

    public static final class LeaderActionsTick implements Tick {
        public static final LeaderActionsTick INSTANCE = new LeaderActionsTick();

        private LeaderActionsTick() {
        }
    }

    public static final class PublishStatsTick implements Tick {
        public static final PublishStatsTick INSTANCE = new PublishStatsTick();

        private PublishStatsTick() {
        }
    }

    /** 向指定地址立即发送 Gossip 的测试命令。 */
    public record SendGossipTo(Address address) {
    }

    /** 从 {@link ClusterDaemon} 同步获取 {@link ClusterCoreDaemon} 引用的命令。 */
    public static final class GetClusterCoreRef {
        public static final GetClusterCoreRef INSTANCE = new GetClusterCoreRef();

        private GetClusterCoreRef() {
        }
    }

    /** 创建 {@link MemberStatus#Up} 一次性监听器的命令。 */
    public record AddOnMemberUpListener(Runnable callback) implements NoSerializationVerificationNeeded {
    }

    /** 创建 {@link MemberStatus#Removed} 一次性监听器的命令。 */
    public record AddOnMemberRemovedListener(Runnable callback) implements NoSerializationVerificationNeeded {
    }

    /** 集群事件订阅管理消息。 */
    public sealed interface SubscriptionMessage permits Subscribe, Unsubscribe, SendCurrentClusterState {
    }

    public record Subscribe(
            ActorRef subscriber,
            ClusterEvent.SubscriptionInitialStateMode initialStateMode,
            Set<Class<?>> to) implements SubscriptionMessage {
    }

    public record Unsubscribe(ActorRef subscriber, Optional<Class<?>> to)
            implements SubscriptionMessage, DeadLetterSuppression {
    }

    public record SendCurrentClusterState(ActorRef receiver) implements SubscriptionMessage {
    }

    /** 向 {@link ClusterDomainEventPublisher} 发送的状态发布消息。 */
    public sealed interface PublishMessage permits PublishChanges, PublishChangesAndCompleteExiting, PublishEvent {
    }

    public record PublishChanges(MembershipState state) implements PublishMessage {
    }

    /**
     * 替换首次本地 Exiting 快照的 {@link PublishChanges}，由发布者应用快照并提交事件后再完成 {@code selfExiting}。
     */
    public record PublishChangesAndCompleteExiting(
            MembershipState state,
            java.util.concurrent.CompletableFuture<io.github.espen7.tapio.Done> selfExiting)
            implements PublishMessage, NoSerializationVerificationNeeded {
    }

    public record PublishEvent(ClusterEvent.ClusterDomainEvent event) implements PublishMessage {
    }

    /**
     * 由 {@code wait-exiting} 关闭任务发送，使成员存在性检查在 {@link ClusterCoreDaemon} 邮箱顺序内执行。
     */
    public record WaitForExiting(java.util.concurrent.CompletableFuture<io.github.espen7.tapio.Done> replyTo)
            implements DeadLetterSuppression, NoSerializationVerificationNeeded {
    }

    /** CoordinatedShutdown 完成退出阶段后通知 {@link ClusterCoreDaemon} 的确认消息。 */
    public static final class ExitingCompleted {
        public static final ExitingCompleted INSTANCE = new ExitingCompleted();

        private ExitingCompleted() {
        }
    }
}
