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
package io.github.espen7.tapio.cluster.ddata;

import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.event.LoggingAdapter;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * INTERNAL API：统计各键序列化体积并在超过阈值时记录告警日志的辅助组件（非线程安全，仅在 {@link Replicator} Actor 内使用）。
 */
@InternalApi
public final class PayloadSizeAggregator {
    private final LoggingAdapter log;
    private final int logSizeExceeding;
    private final int maxFrameSize;
    private final int warnSizeExceeding;
    private final Map<String, Integer> maxPayloadBytes = new HashMap<>();

    /**
     * 构造载荷大小统计器。
     *
     * @param log 日志适配器
     * @param logSizeExceeding 超过该字节阈值时输出日志
     * @param maxFrameSize 远程传输单帧最大字节数
     */
    public PayloadSizeAggregator(LoggingAdapter log, int logSizeExceeding, int maxFrameSize) {
        this.log = Objects.requireNonNull(log, "log");
        this.logSizeExceeding = logSizeExceeding;
        this.maxFrameSize = maxFrameSize;
        this.warnSizeExceeding = maxFrameSize * 3 / 4;
    }

    /** 返回底层允许的最大帧大小。 */
    public int maxFrameSize() {
        return maxFrameSize;
    }

    /**
     * 更新给定键的最新序列化载荷大小，必要时记录日志。
     *
     * @param key 数据键 ID
     * @param size 序列化后的字节长度
     */
    public void updatePayloadSize(String key, int size) {
        if (size > 0) {
            int newMax = (int) (size * 1.1);
            Integer max = maxPayloadBytes.get(key);
            if (max == null || size > max) {
                maxPayloadBytes.put(key, newMax);
                if (size >= logSizeExceeding) {
                    logSize(key, size);
                }
            }
        }
    }

    private void logSize(String key, int size) {
        if (size >= warnSizeExceeding) {
            log.warning(
                    "Distributed data size for [{}] is [{}] bytes. Close to max remote message payload size.",
                    key,
                    size);
        } else {
            log.info("Distributed data size for [{}] is [{}] bytes.", key, size);
        }
    }

    /**
     * 返回指定键历史观测到的近似最大序列化字节数，未记录时返回 {@code 0}。
     *
     * @param key 数据键 ID
     * @return 近似最大字节数
     */
    public int getMaxSize(String key) {
        return maxPayloadBytes.getOrDefault(key, 0);
    }

    /**
     * 移除指定键的大小记录。
     *
     * @param key 数据键 ID
     */
    public void remove(String key) {
        maxPayloadBytes.remove(key);
    }
}
