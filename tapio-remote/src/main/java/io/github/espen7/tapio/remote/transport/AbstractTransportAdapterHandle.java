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
package io.github.espen7.tapio.remote.transport;

import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.annotation.InternalApi;

/**
 * INTERNAL API：包装底层 {@link AssociationHandle} 并为其地址附加协议 scheme 前缀的抽象句柄基类。
 */
@InternalApi
public abstract class AbstractTransportAdapterHandle implements AssociationHandle, SchemeAugmenter {

    protected final Address originalLocalAddress;
    protected final Address originalRemoteAddress;
    protected final AssociationHandle wrappedHandle;
    protected final String addedSchemeIdentifier;
    private final Address localAddress;
    private final Address remoteAddress;

    /**
     * 构造协议适配器句柄。
     *
     * @param originalLocalAddress 原始本地地址
     * @param originalRemoteAddress 原始远端地址
     * @param wrappedHandle 底层关联句柄
     * @param addedSchemeIdentifier 本层附加的 scheme 标识
     */
    protected AbstractTransportAdapterHandle(
            Address originalLocalAddress,
            Address originalRemoteAddress,
            AssociationHandle wrappedHandle,
            String addedSchemeIdentifier) {
        this.originalLocalAddress = originalLocalAddress;
        this.originalRemoteAddress = originalRemoteAddress;
        this.wrappedHandle = wrappedHandle;
        this.addedSchemeIdentifier = addedSchemeIdentifier;
        this.localAddress = augmentScheme(originalLocalAddress);
        this.remoteAddress = augmentScheme(originalRemoteAddress);
    }

    /**
     * 使用底层句柄自身地址构造协议适配器句柄。
     *
     * @param wrappedHandle 底层关联句柄
     * @param addedSchemeIdentifier 本层附加的 scheme 标识
     */
    protected AbstractTransportAdapterHandle(AssociationHandle wrappedHandle, String addedSchemeIdentifier) {
        this(wrappedHandle.localAddress(), wrappedHandle.remoteAddress(), wrappedHandle, addedSchemeIdentifier);
    }

    @Override
    public String addedSchemeIdentifier() {
        return addedSchemeIdentifier;
    }

    @Override
    public Address localAddress() {
        return localAddress;
    }

    @Override
    public Address remoteAddress() {
        return remoteAddress;
    }
}
