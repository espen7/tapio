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
 * INTERNAL API：出站关联建立失败时抛出的端点异常。
 */
@InternalApi
public class EndpointAssociationException extends EndpointException {
    @Serial
    private static final long serialVersionUID = 1L;

    /** 构造关联建立异常。 */
    public EndpointAssociationException(String msg, Throwable cause) {
        super(msg, cause);
    }
}
