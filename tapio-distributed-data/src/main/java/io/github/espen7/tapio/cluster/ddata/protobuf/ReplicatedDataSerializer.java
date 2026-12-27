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
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.cluster.UniqueAddress;
import io.github.espen7.tapio.cluster.ddata.LWWRegister;
import io.github.espen7.tapio.cluster.ddata.LWWRegisterKey;
import io.github.espen7.tapio.cluster.ddata.ORSet;
import io.github.espen7.tapio.cluster.ddata.ORSetKey;
import io.github.espen7.tapio.cluster.ddata.Replicator;
import io.github.espen7.tapio.cluster.ddata.VersionVector;
import io.github.espen7.tapio.serialization.BaseSerializer;
import io.github.espen7.tapio.serialization.SerializerWithStringManifest;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.NotSerializableException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 分布式数据 CRDT 类型与 Key 的 Protobuf 序列化器（与上游 {@code ReplicatedDataSerializer} 对齐）。
 */
public class ReplicatedDataSerializer extends SerializerWithStringManifest implements BaseSerializer {
    private static final String DELETED_DATA_MANIFEST = "DD";
    private static final String VERSION_VECTOR_MANIFEST = "VV";
    private static final String OR_SET_MANIFEST = "O";
    private static final String OR_SET_ADD_DELTA_MANIFEST = "OA";
    private static final String OR_SET_REMOVE_DELTA_MANIFEST = "OR";
    private static final String OR_SET_FULL_DELTA_MANIFEST = "OF";
    private static final String OR_SET_DELTA_GROUP_MANIFEST = "OG";
    private static final String LWW_REGISTER_MANIFEST = "R";
    private static final String OR_SET_KEY_MANIFEST = "OK";
    private static final String LWW_REGISTER_KEY_MANIFEST = "RK";

    private static final byte[] EMPTY_BYTES = new byte[0];

    private final ExtendedActorSystem system;
    private final int identifier;

    /**
     * 构造 CRDT 数据序列化器。
     *
     * @param system 关联的 {@link ExtendedActorSystem}
     */
    public ReplicatedDataSerializer(ExtendedActorSystem system) {
        this.system = system;
        this.identifier = BaseSerializer.identifierFromConfig(getClass(), system);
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
            case ORSet<?> ignored -> OR_SET_MANIFEST;
            case LWWRegister<?> ignored -> LWW_REGISTER_MANIFEST;
            case VersionVector ignored -> VERSION_VECTOR_MANIFEST;
            case ORSet.AddDeltaOp<?> ignored -> OR_SET_ADD_DELTA_MANIFEST;
            case ORSet.RemoveDeltaOp<?> ignored -> OR_SET_REMOVE_DELTA_MANIFEST;
            case ORSet.FullStateDeltaOp<?> ignored -> OR_SET_FULL_DELTA_MANIFEST;
            case ORSet.DeltaGroup<?> ignored -> OR_SET_DELTA_GROUP_MANIFEST;
            case ORSetKey<?> ignored -> OR_SET_KEY_MANIFEST;
            case LWWRegisterKey<?> ignored -> LWW_REGISTER_KEY_MANIFEST;
            case Replicator.Internal.DeletedData ignored -> DELETED_DATA_MANIFEST;
            default -> throw new IllegalArgumentException(
                    "Can't serialize object of type " + o.getClass().getName() + " in [" + getClass().getName() + "]");
        };
    }

    @Override
    public byte[] toBinary(Object o) {
        try {
            return switch (o) {
                case ORSet<?> set -> SerializationSupport.compress(encodeOrSet(set));
                case LWWRegister<?> reg -> encodeLwwRegister(reg);
                case VersionVector vv -> SerializationSupport.encodeVersionVector(vv);
                case ORSet.AddDeltaOp<?> op -> encodeOrSet(op.underlying());
                case ORSet.RemoveDeltaOp<?> op -> encodeOrSet(op.underlying());
                case ORSet.FullStateDeltaOp<?> op -> encodeOrSet(op.underlying());
                case ORSet.DeltaGroup<?> group -> encodeOrSetDeltaGroup(group);
                case ORSetKey<?> key -> encodeKey(key.id());
                case LWWRegisterKey<?> key -> encodeKey(key.id());
                case Replicator.Internal.DeletedData ignored -> EMPTY_BYTES;
                default -> throw new IllegalArgumentException(
                        "Can't serialize object of type " + o.getClass().getName()
                                + " in [" + getClass().getName() + "]");
            };
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public Object fromBinary(byte[] bytes, String manifest) throws NotSerializableException {
        try {
            return switch (manifest) {
                case OR_SET_MANIFEST -> decodeOrSet(SerializationSupport.decompress(bytes));
                case LWW_REGISTER_MANIFEST -> decodeLwwRegister(bytes);
                case VERSION_VECTOR_MANIFEST -> SerializationSupport.readVersionVector(bytes);
                case OR_SET_ADD_DELTA_MANIFEST -> new ORSet.AddDeltaOp<>(decodeOrSet(bytes));
                case OR_SET_REMOVE_DELTA_MANIFEST -> new ORSet.RemoveDeltaOp<>(decodeOrSet(bytes));
                case OR_SET_FULL_DELTA_MANIFEST -> new ORSet.FullStateDeltaOp<>(decodeOrSet(bytes));
                case OR_SET_DELTA_GROUP_MANIFEST -> decodeOrSetDeltaGroup(bytes);
                case OR_SET_KEY_MANIFEST -> ORSetKey.create(decodeKey(bytes));
                case LWW_REGISTER_KEY_MANIFEST -> LWWRegisterKey.create(decodeKey(bytes));
                case DELETED_DATA_MANIFEST -> Replicator.Internal.DeletedData.INSTANCE;
                default -> throw new NotSerializableException(
                        "Unimplemented deserialization of message with manifest [" + manifest
                                + "] in [" + getClass().getName() + "]");
            };
        } catch (NotSerializableException e) {
            throw e;
        } catch (IOException e) {
            NotSerializableException nse = new NotSerializableException(
                    "Failed to deserialize ReplicatedData [" + manifest + "]: " + e.getMessage());
            nse.initCause(e);
            throw nse;
        }
    }

    private byte[] encodeLwwRegister(LWWRegister<?> reg) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writeUniqueAddress(out, 1, reg.updatedBy());
        out.writeInt64(2, reg.timestamp());
        SerializationSupport.writePayload(out, 3, system, reg.value());
        out.flush();
        return baos.toByteArray();
    }

    private LWWRegister<Object> decodeLwwRegister(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        UniqueAddress node = null;
        long timestamp = 0L;
        Object value = null;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> node = SerializationSupport.readUniqueAddress(in.readByteArray());
                case 2 -> timestamp = in.readInt64();
                case 3 -> value = SerializationSupport.readPayload(system, in.readByteArray());
                default -> in.skipField(tag);
            }
        }
        if (node == null) {
            throw new NotSerializableException("Missing node in LWWRegister");
        }
        return new LWWRegister<>(node, value, timestamp);
    }

    private record EncodedOrSetEntry(ByteString payloadBytes, VersionVector dot) {
    }

    private byte[] encodeOrSet(ORSet<?> set) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        SerializationSupport.writeVersionVector(out, 1, set.vvector());
        List<EncodedOrSetEntry> sortedEntries = new ArrayList<>(set.elementsMap().size());
        for (Map.Entry<?, VersionVector> entry : set.elementsMap().entrySet()) {
            byte[] payload = SerializationSupport.serializePayloadBytes(system, entry.getKey());
            sortedEntries.add(new EncodedOrSetEntry(ByteString.copyFrom(payload), entry.getValue()));
        }
        sortedEntries.sort((a, b) -> SerializationSupport.compareByteStringsUnsigned(a.payloadBytes(), b.payloadBytes()));
        for (EncodedOrSetEntry entry : sortedEntries) {
            ByteArrayOutputStream entryBaos = new ByteArrayOutputStream();
            CodedOutputStream entryOut = CodedOutputStream.newInstance(entryBaos);
            entryOut.writeBytes(1, entry.payloadBytes());
            SerializationSupport.writeVersionVector(entryOut, 2, entry.dot());
            entryOut.flush();
            out.writeByteArray(2, entryBaos.toByteArray());
        }
        out.flush();
        return baos.toByteArray();
    }

    private ORSet<Object> decodeOrSet(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        VersionVector vvector = VersionVector.EMPTY;
        Map<Object, VersionVector> elements = new HashMap<>();
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> vvector = SerializationSupport.readVersionVector(in.readByteArray());
                case 2 -> {
                    CodedInputStream entryIn = CodedInputStream.newInstance(in.readByteArray());
                    Object elem = null;
                    VersionVector dot = VersionVector.EMPTY;
                    while (!entryIn.isAtEnd()) {
                        int entryTag = entryIn.readTag();
                        switch (entryTag >>> 3) {
                            case 1 -> elem = SerializationSupport.readPayload(system, entryIn.readByteArray());
                            case 2 -> dot = SerializationSupport.readVersionVector(entryIn.readByteArray());
                            default -> entryIn.skipField(entryTag);
                        }
                    }
                    if (elem != null) {
                        elements.put(elem, dot);
                    }
                }
                default -> in.skipField(tag);
            }
        }
        return new ORSet<>(elements, vvector);
    }

    private byte[] encodeOrSetDeltaGroup(ORSet.DeltaGroup<?> group) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        for (ORSet.DeltaOp op : group.ops()) {
            int entryType;
            byte[] underlyingBytes;
            if (op instanceof ORSet.AddDeltaOp<?> addOp) {
                entryType = 1;
                underlyingBytes = encodeOrSet(addOp.underlying());
            } else if (op instanceof ORSet.RemoveDeltaOp<?> rmOp) {
                entryType = 2;
                underlyingBytes = encodeOrSet(rmOp.underlying());
            } else if (op instanceof ORSet.FullStateDeltaOp<?> fullOp) {
                entryType = 3;
                underlyingBytes = encodeOrSet(fullOp.underlying());
            } else {
                throw new IllegalArgumentException("Unsupported ORSet delta op inside DeltaGroup: " + op.getClass());
            }
            ByteArrayOutputStream entryBaos = new ByteArrayOutputStream();
            CodedOutputStream entryOut = CodedOutputStream.newInstance(entryBaos);
            entryOut.writeInt32(1, entryType);
            entryOut.writeByteArray(2, underlyingBytes);
            entryOut.flush();
            out.writeByteArray(1, entryBaos.toByteArray());
        }
        out.flush();
        return baos.toByteArray();
    }

    private ORSet.DeltaGroup<Object> decodeOrSetDeltaGroup(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        List<ORSet.DeltaOp> ops = new ArrayList<>();
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if ((tag >>> 3) == 1) {
                CodedInputStream entryIn = CodedInputStream.newInstance(in.readByteArray());
                int entryType = 0;
                byte[] underlyingBytes = null;
                while (!entryIn.isAtEnd()) {
                    int entryTag = entryIn.readTag();
                    switch (entryTag >>> 3) {
                        case 1 -> entryType = entryIn.readInt32();
                        case 2 -> underlyingBytes = entryIn.readByteArray();
                        default -> entryIn.skipField(entryTag);
                    }
                }
                if (underlyingBytes == null) {
                    throw new NotSerializableException("Missing ORSet DeltaGroup underlying payload");
                }
                ORSet<Object> underlying = decodeOrSet(underlyingBytes);
                ORSet.DeltaOp op = switch (entryType) {
                    case 1 -> new ORSet.AddDeltaOp<>(underlying);
                    case 2 -> new ORSet.RemoveDeltaOp<>(underlying);
                    case 3 -> new ORSet.FullStateDeltaOp<>(underlying);
                    default -> throw new NotSerializableException("Unknown ORSetDeltaGroup entry type: " + entryType);
                };
                ops.add(op);
            } else {
                in.skipField(tag);
            }
        }
        return new ORSet.DeltaGroup<>(ops);
    }

    private static byte[] encodeKey(String id) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        out.writeString(1, id);
        out.flush();
        return baos.toByteArray();
    }

    private static String decodeKey(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        String id = "";
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if ((tag >>> 3) == 1) {
                id = in.readString();
            } else {
                in.skipField(tag);
            }
        }
        return id;
    }
}
