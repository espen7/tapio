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

import com.typesafe.config.Config;
import io.github.espen7.tapio.annotation.InternalApi;

import java.util.List;

/**
 * INTERNAL API：内置集群配置兼容性检查器，校验 {@code downing-provider-class} 与 SBR 策略一致性。
 */
@InternalApi
public final class JoinConfigCompatCheckCluster extends JoinConfigCompatChecker {
    private static final String DOWNING_PROVIDER_PATH = "tapio.cluster.downing-provider-class";
    private static final String SBR_STRATEGY_PATH = "tapio.cluster.split-brain-resolver.active-strategy";

    @Override
    public List<String> requiredKeys() {
        return List.of(DOWNING_PROVIDER_PATH, SBR_STRATEGY_PATH);
    }

    @Override
    public ConfigValidation check(Config toCheck, Config actualConfig) {
        String toCheckDowningProvider = toCheck.getString(DOWNING_PROVIDER_PATH);
        String actualDowningProvider = actualConfig.getString(DOWNING_PROVIDER_PATH);
        ConfigValidation downingProviderResult = toCheckDowningProvider.equals(actualDowningProvider)
                ? Valid.INSTANCE
                : JoinConfigCompatChecker.checkEquality(List.of(DOWNING_PROVIDER_PATH), toCheck, actualConfig);

        ConfigValidation sbrStrategyResult = (toCheck.hasPath(SBR_STRATEGY_PATH)
                && actualConfig.hasPath(SBR_STRATEGY_PATH))
                ? JoinConfigCompatChecker.checkEquality(List.of(SBR_STRATEGY_PATH), toCheck, actualConfig)
                : Valid.INSTANCE;

        return downingProviderResult.concat(sbrStrategyResult);
    }
}
