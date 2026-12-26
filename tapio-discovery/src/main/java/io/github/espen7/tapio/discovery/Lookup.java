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
package io.github.espen7.tapio.discovery;

import io.github.espen7.tapio.actor.NoSerializationVerificationNeeded;

import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 服务发现查询描述符，指定服务名与可选端口名、协议名。
 *
 * <p>{@code discardCache} 不参与 {@link #equals(Object)} 和 {@link #hashCode()} 判定，与上游 Pekko 对齐。</p>
 */
public final class Lookup implements NoSerializationVerificationNeeded {

    private static final Pattern SRV_QUERY = Pattern.compile("^_(.+?)\\._(.+?)\\.(.+?)$");
    private static final Pattern DOMAIN_NAME = Pattern.compile(
            "^((?![0-9-])[A-Za-z0-9-]{1,63}(?<!-))((\\.(?![0-9-])[A-Za-z0-9-]{1,63}(?<!-)))*$");

    private final String serviceName;
    private final Optional<String> portName;
    private final Optional<String> protocol;
    private final boolean discardCache;

    /**
     * 创建不绕过缓存的 {@link Lookup} 实例。
     */
    public Lookup(String serviceName, Optional<String> portName, Optional<String> protocol) {
        this(serviceName, portName, protocol, false);
    }

    /**
     * 创建指定 {@code discardCache} 标记的 {@link Lookup} 实例。
     */
    public Lookup(String serviceName, Optional<String> portName, Optional<String> protocol, boolean discardCache) {
        if (serviceName == null) {
            throw new IllegalArgumentException("requirement failed: 'serviceName' cannot be null");
        }
        if (serviceName.trim().isEmpty()) {
            throw new IllegalArgumentException("requirement failed: 'serviceName' cannot be empty");
        }
        this.serviceName = serviceName;
        this.portName = portName == null ? Optional.empty() : portName;
        this.protocol = protocol == null ? Optional.empty() : protocol;
        this.discardCache = discardCache;
    }

    public static Lookup create(String serviceName) {
        return new Lookup(serviceName, Optional.empty(), Optional.empty(), false);
    }

    /**
     * 按 RFC 2782 SRV 格式 {@code _portName._protocol.serviceName} 解析为 {@link Lookup}。
     */
    public static Lookup parseSrv(String str) {
        if (str == null) {
            throw new NullPointerException("Unable to create Lookup from passed SRV string. Passed value is 'null'");
        }
        Matcher matcher = SRV_QUERY.matcher(str);
        if (matcher.matches() && validDomainName(matcher.group(3))) {
            return create(matcher.group(3)).withPortName(matcher.group(1)).withProtocol(matcher.group(2));
        }
        throw new IllegalArgumentException("Unable to create Lookup from passed SRV string, invalid format: " + str);
    }

    /**
     * 判断给定字符串是否符合 SRV 格式。
     */
    public static boolean isValidSrv(String srv) {
        if (srv == null) {
            return false;
        }
        Matcher matcher = SRV_QUERY.matcher(srv);
        return matcher.matches() && validDomainName(matcher.group(3));
    }

    private static boolean validDomainName(String name) {
        return DOMAIN_NAME.matcher(name).matches();
    }

    public String serviceName() {
        return serviceName;
    }

    public Optional<String> portName() {
        return portName;
    }

    public Optional<String> protocol() {
        return protocol;
    }

    /**
     * 返回是否要求服务发现实现丢弃缓存并重新解析。
     *
     * @return 为 {@code true} 时请求跳过缓存
     */
    public boolean discardCache() {
        return discardCache;
    }

    public Optional<String> getPortName() {
        return portName;
    }

    public Optional<String> getProtocol() {
        return protocol;
    }

    public Lookup withPortName(String portName) {
        return new Lookup(serviceName, Optional.ofNullable(portName), protocol, discardCache);
    }

    public Lookup withProtocol(String protocol) {
        return new Lookup(serviceName, portName, Optional.ofNullable(protocol), discardCache);
    }

    /**
     * 返回设置 {@code discardCache = true} 的副本，请求实现丢弃缓存结果并重新解析。
     *
     * @return 携带 {@code discardCache} 标记的新 {@link Lookup}
     */
    public Lookup withDiscardCache() {
        return new Lookup(serviceName, portName, protocol, true);
    }

    @Override
    public String toString() {
        if (discardCache) {
            return "Lookup(" + serviceName + "," + portName + "," + protocol + ",discardCache)";
        }
        return "Lookup(" + serviceName + "," + portName + "," + protocol + ")";
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (!(obj instanceof Lookup other)) return false;
        return Objects.equals(serviceName, other.serviceName)
                && Objects.equals(portName, other.portName)
                && Objects.equals(protocol, other.protocol);
    }

    @Override
    public int hashCode() {
        return Objects.hash(serviceName, portName, protocol);
    }
}
