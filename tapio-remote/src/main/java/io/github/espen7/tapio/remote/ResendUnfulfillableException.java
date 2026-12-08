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
 * 当远端通过 NACK 请求重传但对应系统消息已不在发送缓冲区中时抛出的异常。
 */
public class ResendUnfulfillableException extends TapioException {
    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * 构造不可满足的重传异常。
     */
    public ResendUnfulfillableException() {
        super("Unable to fulfill resend request since negatively acknowledged payload is no longer in buffer. "
                + "The resend states between two systems are compromised and cannot be recovered.");
    }
}
