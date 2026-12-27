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
package io.github.espen7.tapio.remote.serialization;

import com.google.protobuf.MessageLite;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.serialization.BaseSerializer;

import java.io.NotSerializableException;
import java.lang.reflect.Method;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 基于 Google Protobuf {@link MessageLite} 的序列化器。
 */
public class ProtobufSerializer implements BaseSerializer {
    private final ExtendedActorSystem system;
    private final int identifier;
    private final ConcurrentHashMap<Class<?>, Method> parseFromCache = new ConcurrentHashMap<>();

    /**
     * 构造 Protobuf 序列化器。
     *
     * @param system 关联的 {@link ExtendedActorSystem}
     */
    public ProtobufSerializer(ExtendedActorSystem system) {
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
    public boolean includeManifest() {
        return true;
    }

    @Override
    public byte[] toBinary(Object o) {
        if (o instanceof MessageLite msg) {
            return msg.toByteArray();
        }
        throw new IllegalArgumentException(
                "Can't serialize a non-protobuf message using protobuf [" + (o == null ? "null" : o) + "]");
    }

    @Override
    public Object fromBinary(byte[] bytes, Class<?> manifest) throws NotSerializableException {
        if (manifest == null) {
            throw new IllegalArgumentException("Need a protobuf message class to be able to serialize bytes using protobuf");
        }
        checkAllowedClass(manifest);
        try {
            Method parseFrom = parseFromCache.computeIfAbsent(manifest, clazz -> {
                try {
                    return clazz.getDeclaredMethod("parseFrom", byte[].class);
                } catch (NoSuchMethodException e) {
                    try {
                        return clazz.getMethod("parseFrom", byte[].class);
                    } catch (NoSuchMethodException e2) {
                        throw new IllegalArgumentException(
                                "Protobuf message [" + clazz.getName() + "] has no parseFrom(byte[]) method", e2);
                    }
                }
            });
            return parseFrom.invoke(null, (Object) bytes);
        } catch (Exception e) {
            NotSerializableException nse = new NotSerializableException(
                    "Cannot deserialize protobuf message [" + manifest.getName() + "]: " + e.getMessage());
            nse.initCause(e);
            throw nse;
        }
    }

    private void checkAllowedClass(Class<?> manifest) throws NotSerializableException {
        if (!MessageLite.class.isAssignableFrom(manifest)) {
            throw new NotSerializableException(
                    "Protobuf serializer rejected non-MessageLite class [" + manifest.getName() + "]");
        }
        com.typesafe.config.Config cfg = system.settings().config();
        if (cfg.hasPath("tapio.remote.serialization.protobuf.allowed-classes")) {
            java.util.List<String> allowed =
                    cfg.getStringList("tapio.remote.serialization.protobuf.allowed-classes");
            if (!allowed.isEmpty()) {
                boolean ok = false;
                for (String name : allowed) {
                    if (name.equals(manifest.getName())) {
                        ok = true;
                        break;
                    }
                    try {
                        Class<?> allowedClass = system.dynamicAccess().getClassFor(name, Object.class);
                        if (allowedClass.isAssignableFrom(manifest)) {
                            ok = true;
                            break;
                        }
                    } catch (ClassNotFoundException ignored) {
                    }
                }
                if (!ok) {
                    throw new NotSerializableException(
                            "Protobuf deserialization rejected class [" + manifest.getName()
                                    + "] not in allowed-classes");
                }
            }
        }
    }
}
