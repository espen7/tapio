/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.espen7.tapio.event;

import io.github.espen7.tapio.actor.AbstractExtensionId;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.actor.Extension;
import io.github.espen7.tapio.annotation.InternalApi;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * INTERNAL API：作为 {@link ActorSystem} 扩展为 logger Actor 分配单调递增的 ID。
 */
@InternalApi
public final class LogExt implements Extension {
    private static final AbstractExtensionId<LogExt> ID = new AbstractExtensionId<>() {
        @Override
        public LogExt createExtension(ExtendedActorSystem system) {
            return new LogExt(system);
        }
    };

    private final AtomicInteger loggerId = new AtomicInteger();

    /**
     * 创建绑定指定系统的 {@link LogExt} 扩展实例。
     *
     * @param system 所属 ExtendedActorSystem
     */
    public LogExt(ExtendedActorSystem system) {
    }

    /**
     * 获取指定 {@link ActorSystem} 的 {@link LogExt} 扩展实例。
     *
     * @param system 目标 ActorSystem
     * @return LogExt 实例
     */
    public static LogExt get(ActorSystem system) {
        return ID.get(system);
    }

    /**
     * 分配下一个单调递增的 logger ID。
     *
     * @return logger ID
     */
    public int id() {
        return loggerId.incrementAndGet();
    }
}
