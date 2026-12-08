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
package io.github.espen7.tapio.cluster;

import java.util.List;
import java.util.Objects;

/**
 * 表示配置兼容性检查失败的 {@link ConfigValidation}，包含全部不兼容描述信息。
 *
 * @param errorMessages 错误消息列表
 */
public record Invalid(List<String> errorMessages) implements ConfigValidation {
    public Invalid {
        errorMessages = List.copyOf(Objects.requireNonNull(errorMessages, "errorMessages"));
    }
}
