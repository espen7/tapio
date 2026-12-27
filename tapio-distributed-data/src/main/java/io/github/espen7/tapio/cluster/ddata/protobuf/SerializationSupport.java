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
import io.github.espen7.tapio.cluster.UniqueAddress;
import io.github.espen7.tapio.cluster.ddata.VersionVector;
import io.github.espen7.tapio.remote.MessageSerializer;
import io.github.espen7.tapio.remote.WireFormats;
import io.github.espen7.tapio.serialization.Serialization;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.NotSerializableException;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * INTERNAL API：分布式数据 Protobuf 序列化器的公共线协议编解码辅助工具。
 */
@InternalApi
public final class SerializationSupport {
    private static final int BUFFER_SIZE = 1024 * 4;
    private static final int MAX_DECOMPRESSED_BYTES = 128 * 1024 * 1024;

    private SerializationSupport() {
    }

    static ActorRef resolveActorRef(ExtendedActorSystem system, String path) {
        return system.provider().resolveActorRef(path);
    }

    static String serializedActorPath(ActorRef ref) {
        return Serialization.serializedActorPath(ref);
    }

    static void writeAddress(CodedOutputStream out, int fieldNum, Address address) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream addrOut = CodedOutputStream.newInstance(baos);
        WireFormats.writeAddressData(addrOut, address);
        addrOut.flush();
        out.writeByteArray(fieldNum, baos.toByteArray());
    }

    static Address readAddress(byte[] bytes) throws IOException {
        return WireFormats.readAddressData(CodedInputStream.newInstance(bytes));
    }

    static void writeUniqueAddress(CodedOutputStream out, int fieldNum, UniqueAddress ua) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream uaOut = CodedOutputStream.newInstance(baos);
        writeAddress(uaOut, 1, ua.address());
        uaOut.writeUInt64(2, ua.longUid());
        uaOut.flush();
        out.writeByteArray(fieldNum, baos.toByteArray());
    }

    static UniqueAddress readUniqueAddress(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        Address address = null;
        long uid = 0L;
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            switch (tag >>> 3) {
                case 1 -> address = readAddress(in.readByteArray());
                case 2 -> uid = in.readUInt64();
                default -> in.skipField(tag);
            }
        }
        return new UniqueAddress(address, uid);
    }

    static void writeVersionVector(CodedOutputStream out, int fieldNum, VersionVector vv) throws IOException {
        out.writeByteArray(fieldNum, encodeVersionVector(vv));
    }

    static byte[] encodeVersionVector(VersionVector vv) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream vvOut = CodedOutputStream.newInstance(baos);
        for (Map.Entry<UniqueAddress, Long> entry : vv.versions().entrySet()) {
            ByteArrayOutputStream entryBaos = new ByteArrayOutputStream();
            CodedOutputStream entryOut = CodedOutputStream.newInstance(entryBaos);
            writeUniqueAddress(entryOut, 1, entry.getKey());
            entryOut.writeInt64(2, entry.getValue());
            entryOut.flush();
            vvOut.writeByteArray(1, entryBaos.toByteArray());
        }
        vvOut.flush();
        return baos.toByteArray();
    }

    static VersionVector readVersionVector(byte[] bytes) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        TreeMap<UniqueAddress, Long> versions = new TreeMap<>();
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if ((tag >>> 3) == 1) {
                CodedInputStream entryIn = CodedInputStream.newInstance(in.readByteArray());
                UniqueAddress ua = null;
                long ver = 0L;
                while (!entryIn.isAtEnd()) {
                    int entryTag = entryIn.readTag();
                    switch (entryTag >>> 3) {
                        case 1 -> ua = readUniqueAddress(entryIn.readByteArray());
                        case 2 -> ver = entryIn.readInt64();
                        default -> entryIn.skipField(entryTag);
                    }
                }
                if (ua != null) {
                    versions.put(ua, ver);
                }
            } else {
                in.skipField(tag);
            }
        }
        return VersionVector.create(versions);
    }

    static byte[] serializePayloadBytes(ExtendedActorSystem system, Object value) throws IOException {
        WireFormats.SerializedMessage sm = MessageSerializer.serialize(system, value);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream pOut = CodedOutputStream.newInstance(baos);
        sm.writePayloadTo(pOut);
        pOut.flush();
        return baos.toByteArray();
    }

    static void writePayload(CodedOutputStream out, int fieldNum, ExtendedActorSystem system, Object value)
            throws IOException {
        out.writeByteArray(fieldNum, serializePayloadBytes(system, value));
    }

    static Object readPayload(ExtendedActorSystem system, byte[] bytes)
            throws IOException, NotSerializableException {
        WireFormats.SerializedMessage sm = WireFormats.SerializedMessage.parsePayloadFrom(
                CodedInputStream.newInstance(bytes));
        return MessageSerializer.deserialize(system, sm);
    }

    static int compareByteStringsUnsigned(ByteString a, ByteString b) {
        return ByteString.unsignedLexicographicalComparator().compare(a, b);
    }

    static byte[] compress(byte[] input) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream(BUFFER_SIZE);
        try (GZIPOutputStream zip = new GZIPOutputStream(bos)) {
            zip.write(input);
        }
        return bos.toByteArray();
    }

    static byte[] decompress(byte[] input) throws IOException {
        try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(input));
             ByteArrayOutputStream out = new ByteArrayOutputStream(BUFFER_SIZE)) {
            byte[] buffer = new byte[BUFFER_SIZE];
            int total = 0;
            int n;
            while ((n = in.read(buffer)) != -1) {
                total += n;
                if (total > MAX_DECOMPRESSED_BYTES) {
                    throw new IOException("Decompressed payload exceeds maximum allowed size of "
                            + MAX_DECOMPRESSED_BYTES + " bytes");
                }
                out.write(buffer, 0, n);
            }
            return out.toByteArray();
        }
    }
}
