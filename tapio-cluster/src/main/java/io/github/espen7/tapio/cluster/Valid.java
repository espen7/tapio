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

/**
 * 表示配置兼容性检查通过的 {@link ConfigValidation} 单例。
 */
public final class Valid implements ConfigValidation {
    /** 单例实例。 */
    public static final Valid INSTANCE = new Valid();

    private Valid() {
    }

    /** Java API：返回 {@link #INSTANCE}。 */
    public static Valid getInstance() {
        return INSTANCE;
    }

    @Override
    public String toString() {
        return "Valid";
    }
}
