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

import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.ReceiveTimeout;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.UniqueAddress;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：协调跨节点直接写一致性（{@code WriteTo}/{@code WriteMajority}/{@code WriteAll}）的临时子 Actor。
 */
@InternalApi
public final class WriteAggregator extends ReadWriteAggregator {

    /** 创建 {@link WriteAggregator} 的 {@link Props}。 */
    public static Props props(
            Key<ReplicatedData> key,
            Replicator.Internal.DataEnvelope envelope,
            Replicator.Internal.Delta delta,
            Replicator.WriteConsistency consistency,
            Optional<Object> req,
            UniqueAddress selfUniqueAddress,
            List<UniqueAddress> nodes,
            Set<UniqueAddress> unreachable,
            boolean shuffle,
            ActorRef replyTo) {
        return Props.create(WriteAggregator.class, () -> new WriteAggregator(
                key, envelope, delta, consistency, req, selfUniqueAddress, nodes, unreachable, shuffle, replyTo))
                .withDeploy(Deploy.local);
    }

    private final Key<ReplicatedData> key;
    private final Replicator.Internal.DataEnvelope envelope;
    private final Replicator.Internal.Delta delta;
    private final Replicator.WriteConsistency consistency;
    private final Optional<Object> req;
    private final UniqueAddress selfUniqueAddress;
    private final List<UniqueAddress> nodes;
    private final Set<UniqueAddress> unreachable;
    private final boolean shuffle;
    private final ActorRef replyTo;
    private final int doneWhenRemainingSize;
    private final Replicator.Internal.Write writeMsg;
    private final Replicator.Internal.DeltaPropagation deltaMsg;
    private final Set<Address> gotWriteNackFrom = new HashSet<>();
    private List<UniqueAddress> primaryNodes = List.of();
    private List<UniqueAddress> secondaryNodes = List.of();

    private WriteAggregator(
            Key<ReplicatedData> key,
            Replicator.Internal.DataEnvelope envelope,
            Replicator.Internal.Delta delta,
            Replicator.WriteConsistency consistency,
            Optional<Object> req,
            UniqueAddress selfUniqueAddress,
            List<UniqueAddress> nodes,
            Set<UniqueAddress> unreachable,
            boolean shuffle,
            ActorRef replyTo) {
        super(consistency.timeout(), nodes);
        this.key = key;
        this.envelope = envelope;
        this.delta = delta;
        this.consistency = consistency;
        this.req = req;
        this.selfUniqueAddress = selfUniqueAddress;
        this.nodes = List.copyOf(nodes);
        this.unreachable = Set.copyOf(unreachable);
        this.shuffle = shuffle;
        this.replyTo = replyTo;
        this.doneWhenRemainingSize = computeDoneWhenRemainingSize();
        this.writeMsg = new Replicator.Internal.Write(key.id(), envelope, Optional.of(selfUniqueAddress));
        if (delta == null) {
            this.deltaMsg = null;
        } else {
            Map<String, Replicator.Internal.Delta> map = new HashMap<>();
            map.put(key.id(), delta);
            this.deltaMsg = new Replicator.Internal.DeltaPropagation(selfUniqueAddress, true, map);
        }
    }

    private int computeDoneWhenRemainingSize() {
        return switch (consistency) {
            case Replicator.WriteTo wt -> nodes.size() - (wt.n() - 1);
            case Replicator.WriteAll ignored -> 0;
            case Replicator.WriteMajority wm -> {
                int n = nodes.size() + 1;
                int w = calculateMajority(wm.minCap(), n, 0);
                log().debug("WriteMajority [{}] [{}] of [{}].", key, w, n);
                yield n - w;
            }
            case Replicator.WriteMajorityPlus wmp -> {
                int n = nodes.size() + 1;
                int w = calculateMajority(wmp.minCap(), n, wmp.additional());
                log().debug("WriteMajorityPlus [{}] [{}] of [{}].", key, w, n);
                yield n - w;
            }
            case Replicator.WriteLocal ignored ->
                    throw new IllegalArgumentException("WriteLocal not supported by WriteAggregator");
        };
    }

    @Override
    protected Duration timeout() {
        return consistency.timeout();
    }

    @Override
    protected List<UniqueAddress> nodes() {
        return nodes;
    }

    @Override
    protected Set<UniqueAddress> unreachable() {
        return unreachable;
    }

    @Override
    protected boolean shuffle() {
        return shuffle;
    }

    @Override
    protected int doneWhenRemainingSize() {
        return doneWhenRemainingSize;
    }

    @Override
    public void preStart() {
        NodesPartition partition = primaryAndSecondaryNodes();
        this.primaryNodes = partition.primary();
        this.secondaryNodes = partition.secondary();

        Object msg = deltaMsg != null ? deltaMsg : writeMsg;
        for (UniqueAddress node : primaryNodes) {
            replica(node).tell(msg, getSelf());
        }
        if (isDone()) {
            reply(false);
        }
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Replicator.Internal.WriteAck.class, ignored -> {
                    remaining.remove(senderAddress());
                    if (isDone()) {
                        reply(false);
                    }
                })
                .match(Replicator.Internal.WriteNack.class, ignored -> {
                    gotWriteNackFrom.add(senderAddress());
                    if (isDone()) {
                        reply(false);
                    }
                })
                .match(Replicator.Internal.DeltaNack.class, ignored -> getSender().tell(writeMsg, getSelf()))
                .match(SendToSecondary.class, ignored -> onSendToSecondary())
                .match(ReceiveTimeout.class, ignored -> reply(true))
                .build();
    }

    private void onSendToSecondary() {
        if (deltaMsg != null) {
            for (UniqueAddress to : primaryNodes) {
                if (remaining.contains(to.address())) {
                    replica(to).tell(writeMsg, getSelf());
                }
            }
        }
        for (UniqueAddress node : secondaryNodes) {
            replica(node).tell(writeMsg, getSelf());
        }
    }

    private Address senderAddress() {
        return getSender().path().address();
    }

    private boolean isDone() {
        if (remaining.size() <= doneWhenRemainingSize || notEnoughNodes()) {
            return true;
        }
        for (Address addr : remaining) {
            if (!gotWriteNackFrom.contains(addr)) {
                return false;
            }
        }
        return true;
    }

    private boolean notEnoughNodes() {
        return doneWhenRemainingSize < 0 || nodes.size() < doneWhenRemainingSize;
    }

    private void reply(boolean isTimeout) {
        boolean isDelete = envelope.data() == Replicator.Internal.DeletedData.INSTANCE;
        boolean isSuccess = remaining.size() <= doneWhenRemainingSize && !notEnoughNodes();
        Object replyMsg;
        if (isSuccess && isDelete) {
            replyMsg = new Replicator.DeleteSuccess<>(key, req);
        } else if (isSuccess) {
            replyMsg = new Replicator.UpdateSuccess<>(key, req);
        } else if (isDelete) {
            replyMsg = new Replicator.ReplicationDeleteFailure<>(key, req);
        } else {
            replyMsg = new Replicator.UpdateTimeout<>(key, req);
        }
        replyTo.tell(replyMsg, getContext().parent());
        getContext().stop(getSelf());
    }
}
