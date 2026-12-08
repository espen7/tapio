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
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.actor.ReceiveTimeout;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.UniqueAddress;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：协调跨节点直接读一致性与 ReadRepair 的临时子 Actor。
 */
@InternalApi
public final class ReadAggregator extends ReadWriteAggregator {

    /** 创建 {@link ReadAggregator} 的 {@link Props}。 */
    public static Props props(
            Key<ReplicatedData> key,
            Replicator.ReadConsistency consistency,
            Optional<Object> req,
            UniqueAddress selfUniqueAddress,
            List<UniqueAddress> nodes,
            Set<UniqueAddress> unreachable,
            boolean shuffle,
            Optional<Replicator.Internal.DataEnvelope> localValue,
            ActorRef replyTo) {
        return Props.create(ReadAggregator.class, () -> new ReadAggregator(
                key, consistency, req, selfUniqueAddress, nodes, unreachable, shuffle, localValue, replyTo))
                .withDeploy(Deploy.local);
    }

    private final Key<ReplicatedData> key;
    private final Replicator.ReadConsistency consistency;
    private final Optional<Object> req;
    private final List<UniqueAddress> nodes;
    private final Set<UniqueAddress> unreachable;
    private final boolean shuffle;
    private final ActorRef replyTo;
    private final int doneWhenRemainingSize;
    private final Replicator.Internal.Read readMsg;
    private Optional<Replicator.Internal.DataEnvelope> result;
    private List<UniqueAddress> secondaryNodes = List.of();

    private ReadAggregator(
            Key<ReplicatedData> key,
            Replicator.ReadConsistency consistency,
            Optional<Object> req,
            UniqueAddress selfUniqueAddress,
            List<UniqueAddress> nodes,
            Set<UniqueAddress> unreachable,
            boolean shuffle,
            Optional<Replicator.Internal.DataEnvelope> localValue,
            ActorRef replyTo) {
        super(consistency.timeout(), nodes);
        this.key = key;
        this.consistency = consistency;
        this.req = req;
        this.nodes = List.copyOf(nodes);
        this.unreachable = Set.copyOf(unreachable);
        this.shuffle = shuffle;
        this.replyTo = replyTo;
        this.result = localValue;
        this.doneWhenRemainingSize = computeDoneWhenRemainingSize();
        this.readMsg = new Replicator.Internal.Read(key.id(), Optional.of(selfUniqueAddress));
    }

    private int computeDoneWhenRemainingSize() {
        return switch (consistency) {
            case Replicator.ReadFrom rf -> nodes.size() - (rf.n() - 1);
            case Replicator.ReadAll ignored -> 0;
            case Replicator.ReadMajority rm -> {
                int n = nodes.size() + 1;
                int r = calculateMajority(rm.minCap(), n, 0);
                log().debug("ReadMajority [{}] [{}] of [{}].", key, r, n);
                yield n - r;
            }
            case Replicator.ReadMajorityPlus rmp -> {
                int n = nodes.size() + 1;
                int r = calculateMajority(rmp.minCap(), n, rmp.additional());
                log().debug("ReadMajorityPlus [{}] [{}] of [{}].", key, r, n);
                yield n - r;
            }
            case Replicator.ReadLocal ignored ->
                    throw new IllegalArgumentException("ReadLocal not supported by ReadAggregator");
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
        List<UniqueAddress> primaryNodes = partition.primary();
        this.secondaryNodes = partition.secondary();

        for (UniqueAddress node : primaryNodes) {
            replica(node).tell(readMsg, getSelf());
        }
        if (remaining.size() == doneWhenRemainingSize) {
            reply(true);
        } else if (doneWhenRemainingSize < 0 || remaining.size() < doneWhenRemainingSize) {
            reply(false);
        }
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Replicator.Internal.ReadResult.class, rr -> {
                    Optional<Replicator.Internal.DataEnvelope> incoming = rr.envelope();
                    if (result.isPresent() && incoming.isPresent()) {
                        result = Optional.of(result.get().merge(incoming.get()));
                    } else if (incoming.isPresent()) {
                        result = incoming;
                    }
                    remaining.remove(getSender().path().address());
                    if (remaining.size() == doneWhenRemainingSize) {
                        reply(true);
                    }
                })
                .match(SendToSecondary.class, ignored -> {
                    for (UniqueAddress node : secondaryNodes) {
                        replica(node).tell(readMsg, getSelf());
                    }
                })
                .match(ReceiveTimeout.class, ignored -> reply(false))
                .build();
    }

    private void reply(boolean ok) {
        if (ok && result.isPresent()) {
            Replicator.Internal.DataEnvelope envelope = result.get();
            getContext().parent().tell(new Replicator.Internal.ReadRepair(key.id(), envelope), getSelf());
            getContext().become(waitReadRepairAck(envelope));
        } else if (ok) {
            replyTo.tell(new Replicator.NotFound<>(key, req), getContext().parent());
            getContext().stop(getSelf());
        } else {
            replyTo.tell(new Replicator.GetFailure<>(key, req), getContext().parent());
            getContext().stop(getSelf());
        }
    }

    private Receive waitReadRepairAck(Replicator.Internal.DataEnvelope envelope) {
        return receiveBuilder()
                .match(Replicator.Internal.ReadRepairAck.class, ignored -> {
                    Object replyMsg = envelope.data() == Replicator.Internal.DeletedData.INSTANCE
                            ? new Replicator.GetDataDeleted<>(key, req)
                            : new Replicator.GetSuccess<>(key, req, envelope.data());
                    replyTo.tell(replyMsg, getContext().parent());
                    getContext().stop(getSelf());
                })
                .match(Replicator.Internal.ReadResult.class, ignored -> remaining.remove(getSender().path().address()))
                .match(SendToSecondary.class, ignored -> { })
                .match(ReceiveTimeout.class, ignored -> { })
                .build();
    }
}
