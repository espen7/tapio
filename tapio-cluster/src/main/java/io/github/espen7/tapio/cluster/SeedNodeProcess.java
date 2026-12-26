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
import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.CoordinatedShutdown;
import io.github.espen7.tapio.annotation.InternalApi;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * INTERNAL API：种子节点初始化探测与配置兼容性验证流程基类。
 */
@InternalApi
public abstract class SeedNodeProcess extends AbstractLoggingActor {
    private static final String JOIN_TO_INCOMPATIBLE_CONFIG_UNENFORCED =
            "Join will be performed because compatibility check is configured to not be enforced.";
    private static final String VALIDATED_INCOMPATIBLE_CONFIG =
            "Cluster validated this node config, but sent back incompatible settings";
    private static final String NODE_SHUTDOWN_WARNING =
            "It's recommended to perform a full cluster shutdown in order to deploy this new version. "
                    + "If a cluster shutdown isn't an option, you may want to disable this protection by setting "
                    + "'tapio.cluster.configuration-compatibility-check.enforce-on-join = off'. "
                    + "Note that disabling it will allow the formation of a cluster with nodes having incompatible "
                    + "configuration settings. This node will be shutdown!";

    protected final Cluster cluster;
    protected final JoinConfigCompatChecker joinConfigCompatChecker;
    protected final Address selfAddress;

    protected SeedNodeProcess(Cluster cluster, JoinConfigCompatChecker joinConfigCompatChecker) {
        this.cluster = cluster;
        this.joinConfigCompatChecker = joinConfigCompatChecker;
        this.selfAddress = cluster.selfAddress();
    }

    private void stopOrBecome(Supplier<Receive> doneBehavior) {
        if (doneBehavior != null) {
            getContext().become(doneBehavior.get());
        } else {
            getContext().stop(getSelf());
        }
    }

    /** INTERNAL API：向候选种子节点发送携带非敏感配置的 {@link InternalClusterAction.InitJoin}。 */
    protected final void receiveJoinSeedNode(Set<Address> seedNodes) {
        Config configToValidate = JoinConfigCompatChecker.filterRequiredKeys(
                joinConfigCompatChecker.requiredKeys(), getContext().system().settings().config(), cluster.settings());
        InternalClusterAction.InitJoin msg = new InternalClusterAction.InitJoin(configToValidate);
        for (Address a : seedNodes) {
            getContext().actorSelection(getContext().parent().path().toStringWithAddress(a)).tell(msg, getSelf());
        }
    }

    /** INTERNAL API：处理不兼容配置 ACK（放行或执行关闭）。 */
    protected final void receiveInitJoinAckIncompatibleConfig(
            Address joinTo, ActorRef origin, Supplier<Receive> doneBehavior) {
        if (cluster.settings().ByPassConfigCompatCheck) {
            logInitJoinAckReceived(origin);
            log().warning("Joining cluster with incompatible configurations. {}",
                    JOIN_TO_INCOMPATIBLE_CONFIG_UNENFORCED);
            getContext().parent().tell(new ClusterUserAction.JoinTo(joinTo), getSelf());
            stopOrBecome(doneBehavior);
        } else {
            log().error("Couldn't join seed nodes because of incompatible cluster configuration. {}",
                    NODE_SHUTDOWN_WARNING);
            getContext().stop(getSelf());
            CoordinatedShutdown.get(getContext().system()).run(
                    CoordinatedShutdown.IncompatibleConfigurationDetectedReason.INSTANCE, Optional.empty());
        }
    }

    /** INTERNAL API：校验集群返回的兼容配置子集并继续加入或停机。 */
    protected final void receiveInitJoinAckCompatibleConfig(
            Address joinTo,
            ActorRef origin,
            InternalClusterAction.CompatibleConfig configCheck,
            Supplier<Receive> doneBehavior) {
        logInitJoinAckReceived(origin);
        ConfigValidation validation;
        try {
            validation = joinConfigCompatChecker.check(
                    configCheck.clusterConfig(), getContext().system().settings().config());
        } catch (Throwable ex) {
            if (!io.github.espen7.tapio.util.NonFatal.apply(ex)) throw ex;
            validation = new Invalid(List.of(
                    "Configuration compatibility check failed with " + ex.getClass().getName() + ": " + ex.getMessage()));
        }
        if (validation instanceof Valid) {
            getContext().parent().tell(new ClusterUserAction.JoinTo(joinTo), getSelf());
            stopOrBecome(doneBehavior);
        } else if (validation instanceof Invalid invalid && cluster.settings().ByPassConfigCompatCheck) {
            log().warning("{}: {}. {}.", VALIDATED_INCOMPATIBLE_CONFIG,
                    String.join(", ", invalid.errorMessages()), JOIN_TO_INCOMPATIBLE_CONFIG_UNENFORCED);
            getContext().parent().tell(new ClusterUserAction.JoinTo(joinTo), getSelf());
            stopOrBecome(doneBehavior);
        } else if (validation instanceof Invalid invalid) {
            log().error("{}: {}. {}", VALIDATED_INCOMPATIBLE_CONFIG,
                    String.join(", ", invalid.errorMessages()), NODE_SHUTDOWN_WARNING);
            getContext().stop(getSelf());
            CoordinatedShutdown.get(getContext().system()).run(
                    CoordinatedShutdown.IncompatibleConfigurationDetectedReason.INSTANCE, Optional.empty());
        }
    }

    /** INTERNAL API：处理未校验配置 ACK 并执行加入。 */
    protected final void receiveInitJoinAckUncheckedConfig(
            Address joinTo, ActorRef origin, Supplier<Receive> doneBehavior) {
        logInitJoinAckReceived(origin);
        log().warning("Joining a cluster without configuration compatibility check feature.");
        getContext().parent().tell(new ClusterUserAction.JoinTo(joinTo), getSelf());
        stopOrBecome(doneBehavior);
    }

    private void logInitJoinAckReceived(ActorRef from) {
        log().info("Received InitJoinAck message from [{}] to [{}]", from, selfAddress);
    }
}
