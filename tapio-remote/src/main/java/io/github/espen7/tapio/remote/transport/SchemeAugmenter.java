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
 * INTERNAL API：在传输协议栈各层之间统一附加和剥离协议 scheme 前缀的辅助接口。
 */
@InternalApi
public interface SchemeAugmenter {

    /**
     * 返回当前适配器附加到协议名之前的 scheme 标识。
     *
     * @return scheme 标识前缀
     */
    String addedSchemeIdentifier();

    /**
     * 将本层 scheme 前缀附加到原始协议名之前。
     *
     * @param originalScheme 原始协议名
     * @return 增强后的协议名
     */
    default String augmentScheme(String originalScheme) {
        return addedSchemeIdentifier() + "." + originalScheme;
    }

    /**
     * 返回附加本层 scheme 前缀后的 {@link Address} 副本。
     *
     * @param address 原始地址
     * @return 增强后的地址
     */
    default Address augmentScheme(Address address) {
        return new Address(augmentScheme(address.protocol()), address.system(), address.host(), address.port());
    }

    /**
     * 若 {@code scheme} 以本层前缀开头，则剥离该前缀。
     *
     * @param scheme 待处理的协议名
     * @return 剥离后的协议名
     */
    default String removeScheme(String scheme) {
        String prefix = addedSchemeIdentifier() + ".";
        if (scheme != null && scheme.startsWith(prefix)) {
            return scheme.substring(prefix.length());
        }
        return scheme;
    }

    /**
     * 返回剥离本层 scheme 前缀后的 {@link Address} 副本。
     *
     * @param address 待处理地址
     * @return 剥离后的地址
     */
    default Address removeScheme(Address address) {
        return new Address(removeScheme(address.protocol()), address.system(), address.host(), address.port());
    }
}
