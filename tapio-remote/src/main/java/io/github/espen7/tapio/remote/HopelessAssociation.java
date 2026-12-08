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
import java.util.Optional;

/**
 * INTERNAL API：系统消息重传不可恢复或超时导致关联彻底失效时抛出的关联问题异常，触发节点隔离。
 */
@InternalApi
public final class HopelessAssociation extends EndpointException implements AssociationProblem {
    @Serial
    private static final long serialVersionUID = 1L;

    private final Address localAddress;
    private final Address remoteAddress;
    private final Optional<Long> uid;
    private final Throwable detailCause;

    /**
     * 构造不可恢复关联异常。
     *
     * @param localAddress 本地地址
     * @param remoteAddress 远端地址
     * @param uid 可选远端系统 UID
     * @param cause 根因异常
     */
    public HopelessAssociation(
            Address localAddress,
            Address remoteAddress,
            Optional<Long> uid,
            Throwable cause) {
        super("Catastrophic association error.", cause);
        this.localAddress = Objects.requireNonNull(localAddress, "localAddress");
        this.remoteAddress = Objects.requireNonNull(remoteAddress, "remoteAddress");
        this.uid = Objects.requireNonNull(uid, "uid");
        this.detailCause = cause;
    }

    public Address localAddress() {
        return localAddress;
    }

    public Address remoteAddress() {
        return remoteAddress;
    }

    public Optional<Long> uid() {
        return uid;
    }

    public Throwable detailCause() {
        return detailCause;
    }
}
