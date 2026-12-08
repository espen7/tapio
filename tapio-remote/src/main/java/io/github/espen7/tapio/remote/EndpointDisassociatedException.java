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

import io.github.espen7.tapio.annotation.InternalApi;

import java.io.Serial;

/**
 * INTERNAL API：端点读取链路意外断开时抛出的异常。
 */
@InternalApi
public class EndpointDisassociatedException extends EndpointException {
    @Serial
    private static final long serialVersionUID = 1L;

    /** 构造断开异常。 */
    public EndpointDisassociatedException(String msg) {
        super(msg);
    }
}
