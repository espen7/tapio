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

import io.github.espen7.tapio.TapioException;

import java.io.Serial;

/**
 * 系统消息重传缓冲区达到配置容量上限时抛出的异常。
 */
public class ResendBufferCapacityReachedException extends TapioException {
    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * 构造容量超限异常。
     *
     * @param capacity 配置的缓冲区最大容量
     */
    public ResendBufferCapacityReachedException(int capacity) {
        super("Resend buffer capacity of [" + capacity + "] has been reached.");
    }
}
