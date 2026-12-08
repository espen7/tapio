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

import io.github.espen7.tapio.annotation.DoNotInherit;

import java.util.ArrayList;
import java.util.List;

/**
 * 加入集群配置兼容性检查结果（{@link Valid} 或 {@link Invalid}）。
 */
@DoNotInherit
public sealed interface ConfigValidation permits Valid, Invalid {

    /**
     * 组合两个校验结果；任一无效时收集全部错误信息并返回 {@link Invalid}。
     *
     * @param that 另一校验结果
     * @return 组合结果
     */
    default ConfigValidation concat(ConfigValidation that) {
        if (this instanceof Invalid a && that instanceof Invalid b) {
            List<String> combined = new ArrayList<>(a.errorMessages().size() + b.errorMessages().size());
            combined.addAll(a.errorMessages());
            combined.addAll(b.errorMessages());
            return new Invalid(combined);
        }
        if (that instanceof Invalid) {
            return that;
        }
        if (this instanceof Invalid) {
            return this;
        }
        return Valid.INSTANCE;
    }
}
