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
import io.github.espen7.tapio.remote.transport.AssociationHandle;

import java.io.Serial;
import java.util.Objects;
import java.util.Optional;

/**
 * INTERNAL API：对端地址不可用或拒绝关联（含被对端隔离）时抛出的关联问题异常。
 */
@InternalApi
public final class InvalidAssociation extends EndpointException implements AssociationProblem {
    @Serial
    private static final long serialVersionUID = 2L;

    private final Address localAddress;
    private final Address remoteAddress;
    private final Optional<AssociationHandle.DisassociateInfo> disassociationInfo;

    /**
     * 构造无效关联异常。
     *
     * @param localAddress 本地地址
     * @param remoteAddress 远端地址
     * @param cause 根因异常
     * @param disassociationInfo 可选断开原因
     */
    public InvalidAssociation(
            Address localAddress,
            Address remoteAddress,
            Throwable cause,
            Optional<AssociationHandle.DisassociateInfo> disassociationInfo) {
        super("Invalid address: " + remoteAddress, cause);
        this.localAddress = Objects.requireNonNull(localAddress, "localAddress");
        this.remoteAddress = Objects.requireNonNull(remoteAddress, "remoteAddress");
        this.disassociationInfo = Objects.requireNonNull(disassociationInfo, "disassociationInfo");
    }

    /** 构造不附带断开原因的无效关联异常。 */
    public InvalidAssociation(Address localAddress, Address remoteAddress, Throwable cause) {
        this(localAddress, remoteAddress, cause, Optional.empty());
    }

    public Address localAddress() {
        return localAddress;
    }

    public Address remoteAddress() {
        return remoteAddress;
    }

    public Optional<AssociationHandle.DisassociateInfo> disassociationInfo() {
        return disassociationInfo;
    }
}
