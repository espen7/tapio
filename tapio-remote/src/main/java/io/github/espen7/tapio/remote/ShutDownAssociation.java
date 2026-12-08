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
package io.github.espen7.tapio.remote;

import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.annotation.InternalApi;

import java.io.Serial;
import java.util.Objects;

/**
 * INTERNAL API：远端因正常停机主动断开关联时抛出的关联问题异常。
 */
@InternalApi
public final class ShutDownAssociation extends EndpointException implements AssociationProblem {
    @Serial
    private static final long serialVersionUID = 1L;

    private final Address localAddress;
    private final Address remoteAddress;

    /**
     * 构造停机断开异常。
     *
     * @param localAddress 本地地址
     * @param remoteAddress 远端地址
     * @param cause 根因异常
     */
    public ShutDownAssociation(Address localAddress, Address remoteAddress, Throwable cause) {
        super("Shut down address: " + remoteAddress, cause);
        this.localAddress = Objects.requireNonNull(localAddress, "localAddress");
        this.remoteAddress = Objects.requireNonNull(remoteAddress, "remoteAddress");
    }

    public Address localAddress() {
        return localAddress;
    }

    public Address remoteAddress() {
        return remoteAddress;
    }
}
