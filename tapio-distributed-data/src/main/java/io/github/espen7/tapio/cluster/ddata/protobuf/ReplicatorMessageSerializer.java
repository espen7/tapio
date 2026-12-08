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
package io.github.espen7.tapio.cluster.ddata.protobuf;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.UniqueAddress;
import io.github.espen7.tapio.cluster.ddata.Key;
import io.github.espen7.tapio.cluster.ddata.PruningState;
import io.github.espen7.tapio.cluster.ddata.ReplicatedData;
import io.github.espen7.tapio.cluster.ddata.Replicator;
import io.github.espen7.tapio.cluster.ddata.VersionVector;
import io.github.espen7.tapio.serialization.BaseSerializer;
import io.github.espen7.tapio.serialization.SerializerWithStringManifest;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.NotSerializableException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * 分布式数据复制协议消息的 Protobuf 序列化器（与上游 {@code ReplicatorMessageSerializer} 对齐）。
 */
public class ReplicatorMessageSerializer extends SerializerWithStringManifest implements BaseSerializer {

    /**
     * INTERNAL API：面向少量热点消息的轻量环形引用缓存，按配置 TTL 定时失效。
     */
    @InternalApi
    public static final class SmallCache<A, B> {
        private record Entry<A, B>(A key, B value) {
        }

        private final AtomicInteger n = new AtomicInteger(0);
        private final int mask;
        private final Entry<A, B>[] elements;
        private final long ttlNanos;
        private final Function<A, B> getOrAddFactory;
        private long lastUsed = System.nanoTime();

        @SuppressWarnings("unchecked")
        public SmallCache(int size, Duration timeToLive, Function<A, B> getOrAddFactory) {
            if ((size & (size - 1)) != 0 || size <= 0) {
                throw new IllegalArgumentException("size must be a power of 2");
            }
            if (size > 32) {
                throw new IllegalArgumentException("size must be <= 32");
            }
            this.mask = size - 1;
            this.elements = (Entry<A, B>[]) new Entry<?, ?>[size];
            this.ttlNanos = timeToLive.toNanos();
            this.getOrAddFactory = getOrAddFactory;
        }

        public B get(A a) {
            return get(a, n.get());
        }

        private B get(A a, int startPos) {
            int end = startPos + elements.length;
            lastUsed = System.nanoTime();
            for (int i = startPos; i < end; i++) {
                Entry<A, B> x = elements[i & mask];
                if (x == null) {
                    return null;
                }
                if (x.key() == a) {
                    return x.value();
                }
            }
            return null;
        }

        public void add(A a, B b) {
            int i = n.incrementAndGet();
            elements[i & mask] = new Entry<>(a, b);
            lastUsed = System.nanoTime();
        }

        public B getOrAdd(A a) {
            int position = n.get();
            B c = get(a, position);
            if (c != null) {
                return c;
            }
            B b2 = getOrAddFactory.apply(a);
            if (position == n.get()) {
                add(a, b2);
                return b2;
            }
            B c2 = get(a);
            if (c2 != null) {
                return c2;
            }
            add(a, b2);
            return b2;
        }

        public void evict() {
            if ((System.nanoTime() - lastUsed) > ttlNanos) {
                for (int i = 0; i < elements.length; i++) {
                    elements[i] = null;
                }
            }
        }
    }

    public static final String GET_MANIFEST = "A";
    public static final String GET_SUCCESS_MANIFEST = "B";
    public static final String NOT_FOUND_MANIFEST = "C";
    public static final String GET_FAILURE_MANIFEST = "D";
    public static final String SUBSCRIBE_MANIFEST = "E";
    public static final String UNSUBSCRIBE_MANIFEST = "F";
    public static final String CHANGED_MANIFEST = "G";
    public static final String DATA_ENVELOPE_MANIFEST = "H";
    public static final String WRITE_MANIFEST = "I";
    public static final String WRITE_ACK_MANIFEST = "J";
    public static final String READ_MANIFEST = "K";
    public static final String READ_RESULT_MANIFEST = "L";
    public static final String STATUS_MANIFEST = "M";
    public static final String GOSSIP_MANIFEST = "N";
    public static final String WRITE_NACK_MANIFEST = "O";
    public static final String DELTA_PROPAGATION_MANIFEST = "Q";
    public static final String DELTA_NACK_MANIFEST = "R";

    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final UniqueAddress DUMMY_ADDRESS = new UniqueAddress(
            new Address("a", "b", "c", 7355), 1L);

    private final ExtendedActorSystem system;
    private final int identifier;
    private final SmallCache<Replicator.Internal.Read, byte[]> readCache;
    private final SmallCache<Replicator.Internal.Write, byte[]> writeCache;

    /**
     * 构造分布式数据复制消息序列化器。
     *
     * @param system 关联的 {@link ExtendedActorSystem}
     */
    public ReplicatorMessageSerializer(ExtendedActorSystem system) {
        this.system = system;
        this.identifier = BaseSerializer.identifierFromConfig(getClass(), system);
        Duration cacheTtl = system.settings().config()
                .getDuration("tapio.cluster.distributed-data.serializer-cache-time-to-live");
        this.readCache = new SmallCache<>(4, cacheTtl, this::encodeReadUnchecked);
        this.writeCache = new SmallCache<>(4, cacheTtl, this::encodeWriteUnchecked);
        system.scheduler().scheduleWithFixedDelay(
                cacheTtl,
                cacheTtl.dividedBy(2),
                () -> {
                    readCache.evict();
                    writeCache.evict();
                },
                system.dispatchers().internalDispatcher());
    }

    @Override
    public ExtendedActorSystem system() {
        return system;
    }

    @Override
    public int identifier() {
        return identifier;
    }

    @Override
    public String manifest(Object o) {
        return switch (o) {
            case Replicator.Internal.DataEnvelope ignored -> DATA_ENVELOPE_MANIFEST;
            case Replicator.Internal.Write ignored -> WRITE_MANIFEST;
            case Replicator.Internal.WriteAck ignored -> WRITE_ACK_MANIFEST;
            case Replicator.Internal.Read ignored -> READ_MANIFEST;
            case Replicator.Internal.ReadResult ignored -> READ_RESULT_MANIFEST;
            case Replicator.Internal.DeltaPropagation ignored -> DELTA_PROPAGATION_MANIFEST;
            case Replicator.Internal.Status ignored -> STATUS_MANIFEST;
            case Replicator.Get<?> ignored -> GET_MANIFEST;
            case Replicator.GetSuccess<?> ignored -> GET_SUCCESS_MANIFEST;
            case Replicator.Changed<?> ignored -> CHANGED_MANIFEST;
            case Replicator.NotFound<?> ignored -> NOT_FOUND_MANIFEST;
            case Replicator.GetFailure<?> ignored -> GET_FAILURE_MANIFEST;
            case Replicator.Subscribe<?> ignored -> SUBSCRIBE_MANIFEST;
            case Replicator.Unsubscribe<?> ignored -> UNSUBSCRIBE_MANIFEST;
            case Replicator.Internal.Gossip ignored -> GOSSIP_MANIFEST;
            case Replicator.Internal.WriteNack ignored -> WRITE_NACK_MANIFEST;
            case Replicator.Internal.DeltaNack ignored -> DELTA_NACK_MANIFEST;
            default -> throw new IllegalArgumentException(
                    "Can't serialize object of type " + o.getClass() + " in [" + getClass().getName() + "]");
        };
    }

    @Override
    public byte[] toBinary(Object o) {
        try {
            return switch (o) {
                case Replicator.Internal.DataEnvelope env -> encodeDataEnvelope(env);
                case Replicator.Internal.Write w -> writeCache.getOrAdd(w);
                case Replicator.Internal.WriteAck ignored -> EMPTY_BYTES;
                case Replicator.Internal.Read r -> readCache.getOrAdd(r);
                case Replicator.Internal.ReadResult rr -> encodeReadResult(rr);
                case Replicator.Internal.Status s -> encodeStatus(s);
                case Replicator.Internal.DeltaPropagation dp -> encodeDeltaPropagation(dp);
                case Replicator.Get<?> g -> encodeGet(g);
                case Replicator.GetSuccess<?> gs -> encodeGetSuccess(gs);
                case Replicator.Changed<?> c -> encodeChanged(c);
                case Replicator.NotFound<?> nf -> encodeNotFound(nf);
                case Replicator.GetFailure<?> gf -> encodeGetFailure(gf);
                case Replicator.Subscribe<?> sub -> encodeSubscribe(sub);
                case Replicator.Unsubscribe<?> unsub -> encodeUnsubscribe(unsub);
                case Replicator.Internal.Gossip g -> SerializationSupport.compress(encodeGossip(g));
                case Replicator.Internal.WriteNack ignored -> EMPTY_BYTES;
                case Replicator.Internal.DeltaNack ignored -> EMPTY_BYTES;
                default -> throw new IllegalArgumentException(
                        "Can't serialize object of type " + o.getClass() + " in [" + getClass().getName() + "]");
            };
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public Object fromBinary(byte[] bytes, String manifest) throws NotSerializableException {
        try {
            return switch (manifest) {
                case GET_MANIFEST -> decodeGet(bytes);
                case GET_SUCCESS_MANIFEST -> decodeGetSuccess(bytes);
                case NOT_FOUND_MANIFEST -> decodeNotFound(bytes);
                case GET_FAILURE_MANIFEST -> decodeGetFailure(bytes);
                case SUBSCRIBE_MANIFEST -> decodeSubscribe(bytes);
                case UNSUBSCRIBE_MANIFEST -> decodeUnsubscribe(bytes);
                case CHANGED_MANIFEST -> decodeChanged(bytes);
                case DATA_ENVELOPE_MANIFEST -> decodeDataEnvelope(bytes);
                case WRITE_MANIFEST -> decodeWrite(bytes);
                case WRITE_ACK_MANIFEST -> Replicator.Internal.WriteAck.INSTANCE;
                case READ_MANIFEST -> decodeRead(bytes);
                case READ_RESULT_MANIFEST -> decodeReadResult(bytes);
                case STATUS_MANIFEST -> decodeStatus(bytes);
                case GOSSIP_MANIFEST -> decodeGossip(SerializationSupport.decompress(bytes));
                case DELTA_PROPAGATION_MANIFEST -> decodeDeltaPropagation(bytes);
                case WRITE_NACK_MANIFEST -> Replicator.Internal.WriteNack.INSTANCE;
                case DELTA_NACK_MANIFEST -> Replicator.Internal.DeltaNack.INSTANCE;
                default -> throw new NotSerializableException(
                        "Unimplemented deserialization of message with manifest [" + manifest
                                + "] in [" + getClass().getName() + "]");
            };
        } catch (NotSerializableException e) {
            throw e;
        } catch (IOException e) {
            NotSerializableException nse = new NotSerializableException(
                    "Failed to deserialize ReplicatorMessage [" + manifest + "]: " + e.getMessage());
            nse.initCause(e);
            throw nse;
        }
    }

    private byte[] encodeReadUnchecked(Replicator.Internal.Read read) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            CodedOutputStream out = CodedOutputStream.newInstance(baos);
            out.writeString(1, read.key());
            if (read.fromNode().isPresent()) {
                SerializationSupport.writeUniqueAddress(out, 2, read.fromNode().get());
            }
            out.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Replicator.Internal.Read decodeRead(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        String key = "";
        UniqueAddress fromNode = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = in.readString();
                case 2 -> fromNode = SerializationSupport.readUniqueAddress(in.readByteArray());
                default -> in.skipField(tag);
            }
        }
        return new Replicator.Internal.Read(key, Optional.ofNullable(fromNode));
    }

    private byte[] encodeWriteUnchecked(Replicator.Internal.Write write) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            CodedOutputStream out = CodedOutputStream.newInstance(baos);
            out.writeString(1, write.key());
            out.writeByteArray(2, encodeDataEnvelope(write.envelope()));
            if (write.fromNode().isPresent()) {
                SerializationSupport.writeUniqueAddress(out, 3, write.fromNode().get());
            }
            out.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Replicator.Internal.Write decodeWrite(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        String key = "";
        Replicator.Internal.DataEnvelope envelope = null;
        UniqueAddress fromNode = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = in.readString();
                case 2 -> envelope = decodeDataEnvelope(in.readByteArray());
                case 3 -> fromNode = SerializationSupport.readUniqueAddress(in.readByteArray());
                default -> in.skipField(tag);
            }
        }
        return new Replicator.Internal.Write(key, envelope, Optional.ofNullable(fromNode));
    }

    private byte[] encodeReadResult(Replicator.Internal.ReadResult rr) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        if (rr.envelope().isPresent()) {
            out.writeByteArray(1, encodeDataEnvelope(rr.envelope().get()));
        }
        out.flush();
        return baos.toByteArray();
    }

    private Replicator.Internal.ReadResult decodeReadResult(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Replicator.Internal.DataEnvelope envelope = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if ((tag >>> 3) == 1) {
                envelope = decodeDataEnvelope(in.readByteArray());
            } else {
                in.skipField(tag);
            }
        }
        return new Replicator.Internal.ReadResult(Optional.ofNullable(envelope));
    }

    private byte[] encodeDataEnvelope(Replicator.Internal.DataEnvelope env) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writePayload(out, 1, system, env.data());

        if (!env.pruning().isEmpty()) {
            TreeMap<UniqueAddress, PruningState> sortedPruning = new TreeMap<>(env.pruning());
            for (Map.Entry<UniqueAddress, PruningState> entry : sortedPruning.entrySet()) {
                ByteArrayOutputStream pBaos = new ByteArrayOutputStream();
                CodedOutputStream pOut = CodedOutputStream.newInstance(pBaos);
                SerializationSupport.writeUniqueAddress(pOut, 1, entry.getKey());
                PruningState state = entry.getValue();
                if (state instanceof PruningState.PruningInitialized init) {
                    List<Address> sortedSeen = new ArrayList<>(init.seen());
                    sortedSeen.sort(Member.ADDRESS_ORDERING);
                    for (Address a : sortedSeen) {
                        SerializationSupport.writeAddress(pOut, 2, a);
                    }
                    SerializationSupport.writeUniqueAddress(pOut, 3, init.owner());
                    pOut.writeBool(4, false);
                } else if (state instanceof PruningState.PruningPerformed perf) {
                    pOut.writeBool(4, true);
                    pOut.writeInt64(5, perf.obsoleteTime());
                    SerializationSupport.writeUniqueAddress(pOut, 3, DUMMY_ADDRESS);
                }
                pOut.flush();
                out.writeByteArray(2, pBaos.toByteArray());
            }
        }

        if (!env.deltaVersions().isEmpty()) {
            SerializationSupport.writeVersionVector(out, 3, env.deltaVersions());
        }
        out.flush();
        return baos.toByteArray();
    }

    private Replicator.Internal.DataEnvelope decodeDataEnvelope(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        ReplicatedData data = null;
        Map<UniqueAddress, PruningState> pruning = new HashMap<>();
        VersionVector deltaVersions = VersionVector.EMPTY;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> data = (ReplicatedData) SerializationSupport.readPayload(system, in.readByteArray());
                case 2 -> {
                    CodedInputStream pIn = CodedInputStream.newInstance(in.readByteArray());
                    UniqueAddress removed = null;
                    Set<Address> seen = new HashSet<>();
                    UniqueAddress owner = null;
                    boolean performed = false;
                    boolean hasObsoleteTime = false;
                    long obsoleteTime = Long.MAX_VALUE;
                    while (!pIn.isAtEnd()) {
                        int pTag = pIn.readTag();
                        switch (pTag >>> 3) {
                            case 1 -> removed = SerializationSupport.readUniqueAddress(pIn.readByteArray());
                            case 2 -> seen.add(SerializationSupport.readAddress(pIn.readByteArray()));
                            case 3 -> owner = SerializationSupport.readUniqueAddress(pIn.readByteArray());
                            case 4 -> performed = pIn.readBool();
                            case 5 -> {
                                obsoleteTime = pIn.readInt64();
                                hasObsoleteTime = true;
                            }
                            default -> pIn.skipField(pTag);
                        }
                    }
                    if (removed != null) {
                        PruningState ps = performed
                                ? new PruningState.PruningPerformed(hasObsoleteTime ? obsoleteTime : Long.MAX_VALUE)
                                : new PruningState.PruningInitialized(owner, seen);
                        pruning.put(removed, ps);
                    }
                }
                case 3 -> deltaVersions = SerializationSupport.readVersionVector(in.readByteArray());
                default -> in.skipField(tag);
            }
        }
        return new Replicator.Internal.DataEnvelope(data, pruning, deltaVersions);
    }

    private byte[] encodeStatus(Replicator.Internal.Status status) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        out.writeInt32(1, status.chunk());
        out.writeInt32(2, status.totChunks());
        for (Map.Entry<String, Replicator.Internal.DigestEntry> entry : status.digests().entrySet()) {
            ByteArrayOutputStream eBaos = new ByteArrayOutputStream();
            CodedOutputStream eOut = CodedOutputStream.newInstance(eBaos);
            eOut.writeString(1, entry.getKey());
            eOut.writeBytes(2, entry.getValue().digest());
            if (entry.getValue().usedTimestamp() != 0L) {
                eOut.writeInt64(3, entry.getValue().usedTimestamp());
            }
            eOut.flush();
            out.writeByteArray(3, eBaos.toByteArray());
        }
        if (status.toSystemUid().isPresent()) {
            out.writeInt64(4, status.toSystemUid().get());
        }
        if (status.fromSystemUid().isPresent()) {
            out.writeInt64(5, status.fromSystemUid().get());
        }
        out.flush();
        return baos.toByteArray();
    }

    private Replicator.Internal.Status decodeStatus(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        int chunk = 0;
        int totChunks = 1;
        Map<String, Replicator.Internal.DigestEntry> digests = new HashMap<>();
        Long toUid = null;
        Long fromUid = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> chunk = in.readInt32();
                case 2 -> totChunks = in.readInt32();
                case 3 -> {
                    CodedInputStream eIn = CodedInputStream.newInstance(in.readByteArray());
                    String key = "";
                    ByteString digest = ByteString.EMPTY;
                    long ts = 0L;
                    while (!eIn.isAtEnd()) {
                        int eTag = eIn.readTag();
                        switch (eTag >>> 3) {
                            case 1 -> key = eIn.readString();
                            case 2 -> digest = eIn.readBytes();
                            case 3 -> ts = eIn.readInt64();
                            default -> eIn.skipField(eTag);
                        }
                    }
                    digests.put(key, new Replicator.Internal.DigestEntry(digest, ts));
                }
                case 4 -> toUid = in.readInt64();
                case 5 -> fromUid = in.readInt64();
                default -> in.skipField(tag);
            }
        }
        return new Replicator.Internal.Status(
                digests, chunk, totChunks, Optional.ofNullable(toUid), Optional.ofNullable(fromUid));
    }

    private byte[] encodeGossip(Replicator.Internal.Gossip gossip) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        out.writeBool(1, gossip.sendBack());
        for (Map.Entry<String, Replicator.Internal.GossipEntry> entry : gossip.updatedData().entrySet()) {
            ByteArrayOutputStream eBaos = new ByteArrayOutputStream();
            CodedOutputStream eOut = CodedOutputStream.newInstance(eBaos);
            eOut.writeString(1, entry.getKey());
            eOut.writeByteArray(2, encodeDataEnvelope(entry.getValue().envelope()));
            if (entry.getValue().usedTimestamp() != 0L) {
                eOut.writeInt64(3, entry.getValue().usedTimestamp());
            }
            eOut.flush();
            out.writeByteArray(2, eBaos.toByteArray());
        }
        if (gossip.toSystemUid().isPresent()) {
            out.writeInt64(3, gossip.toSystemUid().get());
        }
        if (gossip.fromSystemUid().isPresent()) {
            out.writeInt64(4, gossip.fromSystemUid().get());
        }
        out.flush();
        return baos.toByteArray();
    }

    private Replicator.Internal.Gossip decodeGossip(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        boolean sendBack = false;
        Map<String, Replicator.Internal.GossipEntry> updatedData = new HashMap<>();
        Long toUid = null;
        Long fromUid = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> sendBack = in.readBool();
                case 2 -> {
                    CodedInputStream eIn = CodedInputStream.newInstance(in.readByteArray());
                    String key = "";
                    Replicator.Internal.DataEnvelope env = null;
                    long ts = 0L;
                    while (!eIn.isAtEnd()) {
                        int eTag = eIn.readTag();
                        switch (eTag >>> 3) {
                            case 1 -> key = eIn.readString();
                            case 2 -> env = decodeDataEnvelope(eIn.readByteArray());
                            case 3 -> ts = eIn.readInt64();
                            default -> eIn.skipField(eTag);
                        }
                    }
                    if (env != null) {
                        updatedData.put(key, new Replicator.Internal.GossipEntry(env, ts));
                    }
                }
                case 3 -> toUid = in.readInt64();
                case 4 -> fromUid = in.readInt64();
                default -> in.skipField(tag);
            }
        }
        return new Replicator.Internal.Gossip(
                updatedData, sendBack, Optional.ofNullable(toUid), Optional.ofNullable(fromUid));
    }

    private byte[] encodeDeltaPropagation(Replicator.Internal.DeltaPropagation dp) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writeUniqueAddress(out, 1, dp.fromNodeAddress());
        if (dp.reply()) {
            out.writeBool(2, true);
        }
        for (Map.Entry<String, Replicator.Internal.Delta> entry : dp.deltas().entrySet()) {
            Replicator.Internal.Delta delta = entry.getValue();
            ByteArrayOutputStream eBaos = new ByteArrayOutputStream();
            CodedOutputStream eOut = CodedOutputStream.newInstance(eBaos);
            eOut.writeString(1, entry.getKey());
            eOut.writeByteArray(2, encodeDataEnvelope(delta.dataEnvelope()));
            eOut.writeInt64(3, delta.fromSeqNr());
            if (delta.toSeqNr() != delta.fromSeqNr()) {
                eOut.writeInt64(4, delta.toSeqNr());
            }
            eOut.flush();
            out.writeByteArray(3, eBaos.toByteArray());
        }
        out.flush();
        return baos.toByteArray();
    }

    private Replicator.Internal.DeltaPropagation decodeDeltaPropagation(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        UniqueAddress fromNode = null;
        boolean reply = false;
        Map<String, Replicator.Internal.Delta> deltas = new HashMap<>();
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> fromNode = SerializationSupport.readUniqueAddress(in.readByteArray());
                case 2 -> reply = in.readBool();
                case 3 -> {
                    CodedInputStream eIn = CodedInputStream.newInstance(in.readByteArray());
                    String key = "";
                    Replicator.Internal.DataEnvelope env = null;
                    long fromSeqNr = 0L;
                    boolean hasToSeqNr = false;
                    long toSeqNr = 0L;
                    while (!eIn.isAtEnd()) {
                        int eTag = eIn.readTag();
                        switch (eTag >>> 3) {
                            case 1 -> key = eIn.readString();
                            case 2 -> env = decodeDataEnvelope(eIn.readByteArray());
                            case 3 -> fromSeqNr = eIn.readInt64();
                            case 4 -> {
                                toSeqNr = eIn.readInt64();
                                hasToSeqNr = true;
                            }
                            default -> eIn.skipField(eTag);
                        }
                    }
                    if (env != null) {
                        deltas.put(key, new Replicator.Internal.Delta(
                                env, fromSeqNr, hasToSeqNr ? toSeqNr : fromSeqNr));
                    }
                }
                default -> in.skipField(tag);
            }
        }
        return new Replicator.Internal.DeltaPropagation(fromNode, reply, deltas);
    }

    private byte[] encodeGet(Replicator.Get<?> get) throws IOException {
        long timeoutMillis = get.consistency().timeout().toMillis();
        if (timeoutMillis > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("Timeouts must fit in a 32-bit unsigned int");
        }
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writePayload(out, 1, system, get.key());
        out.writeInt32(2, (int) timeoutMillis);
        switch (get.consistency()) {
            case Replicator.ReadLocal ignored -> out.writeInt32(3, 1);
            case Replicator.ReadFrom rf -> out.writeInt32(3, rf.n());
            case Replicator.ReadMajority rm -> {
                out.writeInt32(3, 0);
                if (rm.minCap() != 0) {
                    out.writeInt32(5, rm.minCap());
                }
            }
            case Replicator.ReadMajorityPlus rmp -> {
                out.writeInt32(3, 0);
                if (rmp.minCap() != 0) {
                    out.writeInt32(5, rmp.minCap());
                }
                if (rmp.additional() != 0) {
                    out.writeInt32(6, rmp.additional());
                }
            }
            case Replicator.ReadAll ignored -> out.writeInt32(3, -1);
        }
        if (get.request().isPresent()) {
            SerializationSupport.writePayload(out, 4, system, get.request().get());
        }
        out.flush();
        return baos.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private Replicator.Get<ReplicatedData> decodeGet(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Key<ReplicatedData> key = null;
        int rawTimeout = 0;
        int consistencyCode = 1;
        int minCap = 0;
        boolean hasAdditional = false;
        int additional = 0;
        Object request = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = (Key<ReplicatedData>) SerializationSupport.readPayload(system, in.readByteArray());
                case 2 -> rawTimeout = in.readInt32();
                case 3 -> consistencyCode = in.readInt32();
                case 4 -> request = SerializationSupport.readPayload(system, in.readByteArray());
                case 5 -> minCap = in.readInt32();
                case 6 -> {
                    additional = in.readInt32();
                    hasAdditional = true;
                }
                default -> in.skipField(tag);
            }
        }
        long timeoutMillis = Integer.toUnsignedLong(rawTimeout);
        Duration timeout = Duration.ofMillis(timeoutMillis);
        Replicator.ReadConsistency consistency = switch (consistencyCode) {
            case 0 -> hasAdditional
                    ? new Replicator.ReadMajorityPlus(timeout, additional, minCap)
                    : new Replicator.ReadMajority(timeout, minCap);
            case -1 -> new Replicator.ReadAll(timeout);
            case 1 -> Replicator.ReadLocal.INSTANCE;
            default -> new Replicator.ReadFrom(consistencyCode, timeout);
        };
        return new Replicator.Get<>(key, consistency, Optional.ofNullable(request));
    }

    private byte[] encodeGetSuccess(Replicator.GetSuccess<?> gs) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writePayload(out, 1, system, gs.key());
        SerializationSupport.writePayload(out, 2, system, gs.dataValue());
        if (gs.request().isPresent()) {
            SerializationSupport.writePayload(out, 3, system, gs.request().get());
        }
        out.flush();
        return baos.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private Replicator.GetSuccess<ReplicatedData> decodeGetSuccess(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Key<ReplicatedData> key = null;
        ReplicatedData data = null;
        Object request = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = (Key<ReplicatedData>) SerializationSupport.readPayload(system, in.readByteArray());
                case 2 -> data = (ReplicatedData) SerializationSupport.readPayload(system, in.readByteArray());
                case 3 -> request = SerializationSupport.readPayload(system, in.readByteArray());
                default -> in.skipField(tag);
            }
        }
        return new Replicator.GetSuccess<>(key, Optional.ofNullable(request), data);
    }

    private byte[] encodeKeyOptionalRequest(Key<?> key, Optional<Object> request) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writePayload(out, 1, system, key);
        if (request.isPresent()) {
            SerializationSupport.writePayload(out, 2, system, request.get());
        }
        out.flush();
        return baos.toByteArray();
    }

    private byte[] encodeNotFound(Replicator.NotFound<?> nf) throws IOException {
        return encodeKeyOptionalRequest(nf.key(), nf.request());
    }

    @SuppressWarnings("unchecked")
    private Replicator.NotFound<ReplicatedData> decodeNotFound(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Key<ReplicatedData> key = null;
        Object request = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = (Key<ReplicatedData>) SerializationSupport.readPayload(system, in.readByteArray());
                case 2 -> request = SerializationSupport.readPayload(system, in.readByteArray());
                default -> in.skipField(tag);
            }
        }
        return new Replicator.NotFound<>(key, Optional.ofNullable(request));
    }

    private byte[] encodeGetFailure(Replicator.GetFailure<?> gf) throws IOException {
        return encodeKeyOptionalRequest(gf.key(), gf.request());
    }

    @SuppressWarnings("unchecked")
    private Replicator.GetFailure<ReplicatedData> decodeGetFailure(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Key<ReplicatedData> key = null;
        Object request = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = (Key<ReplicatedData>) SerializationSupport.readPayload(system, in.readByteArray());
                case 2 -> request = SerializationSupport.readPayload(system, in.readByteArray());
                default -> in.skipField(tag);
            }
        }
        return new Replicator.GetFailure<>(key, Optional.ofNullable(request));
    }

    private byte[] encodeSubscribe(Replicator.Subscribe<?> sub) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writePayload(out, 1, system, sub.key());
        out.writeString(2, SerializationSupport.serializedActorPath(sub.subscriber()));
        out.flush();
        return baos.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private Replicator.Subscribe<ReplicatedData> decodeSubscribe(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Key<ReplicatedData> key = null;
        String refPath = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = (Key<ReplicatedData>) SerializationSupport.readPayload(system, in.readByteArray());
                case 2 -> refPath = in.readString();
                default -> in.skipField(tag);
            }
        }
        ActorRef ref = SerializationSupport.resolveActorRef(system, refPath);
        return new Replicator.Subscribe<>(key, ref);
    }

    private byte[] encodeUnsubscribe(Replicator.Unsubscribe<?> unsub) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writePayload(out, 1, system, unsub.key());
        out.writeString(2, SerializationSupport.serializedActorPath(unsub.subscriber()));
        out.flush();
        return baos.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private Replicator.Unsubscribe<ReplicatedData> decodeUnsubscribe(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Key<ReplicatedData> key = null;
        String refPath = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = (Key<ReplicatedData>) SerializationSupport.readPayload(system, in.readByteArray());
                case 2 -> refPath = in.readString();
                default -> in.skipField(tag);
            }
        }
        ActorRef ref = SerializationSupport.resolveActorRef(system, refPath);
        return new Replicator.Unsubscribe<>(key, ref);
    }

    private byte[] encodeChanged(Replicator.Changed<?> changed) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writePayload(out, 1, system, changed.key());
        SerializationSupport.writePayload(out, 2, system, changed.dataValue());
        out.flush();
        return baos.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private Replicator.Changed<ReplicatedData> decodeChanged(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Key<ReplicatedData> key = null;
        ReplicatedData data = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> key = (Key<ReplicatedData>) SerializationSupport.readPayload(system, in.readByteArray());
                case 2 -> data = (ReplicatedData) SerializationSupport.readPayload(system, in.readByteArray());
                default -> in.skipField(tag);
            }
        }
        return new Replicator.Changed<>(key, data);
    }
}
