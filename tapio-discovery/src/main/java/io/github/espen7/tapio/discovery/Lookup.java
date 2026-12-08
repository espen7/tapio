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

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 服务发现查询描述符，指定服务名与可选端口名、协议名。
 */
public record Lookup(String serviceName, Optional<String> portName, Optional<String> protocol)
        implements NoSerializationVerificationNeeded {

    private static final Pattern SRV_QUERY = Pattern.compile("^_(.+?)\\._(.+?)\\.(.+?)$");
    private static final Pattern DOMAIN_NAME = Pattern.compile(
            "^((?![0-9-])[A-Za-z0-9-]{1,63}(?<!-))((\\.(?![0-9-])[A-Za-z0-9-]{1,63}(?<!-)))*$");

    public Lookup {
        if (serviceName == null) {
            throw new IllegalArgumentException("requirement failed: 'serviceName' cannot be null");
        }
        if (serviceName.trim().isEmpty()) {
            throw new IllegalArgumentException("requirement failed: 'serviceName' cannot be empty");
        }
        portName = portName == null ? Optional.empty() : portName;
        protocol = protocol == null ? Optional.empty() : protocol;
    }

    public static Lookup create(String serviceName) {
        return new Lookup(serviceName, Optional.empty(), Optional.empty());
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

    public Optional<String> getPortName() {
        return portName;
    }

    public Optional<String> getProtocol() {
        return protocol;
    }

    public Lookup withPortName(String portName) {
        return new Lookup(serviceName, Optional.ofNullable(portName), protocol);
    }

    public Lookup withProtocol(String protocol) {
        return new Lookup(serviceName, portName, Optional.ofNullable(protocol));
    }
}
