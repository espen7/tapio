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
package io.github.espen7.tapio.dispatch;

import io.github.espen7.tapio.actor.ActorRef;

import java.util.Queue;

/**
 * 优先处理 {@link ControlMessage} 的队列语义接口。
 */
public interface ControlAwareMessageQueueSemantics extends QueueBasedMessageQueue {

    /**
     * 返回高优先级控制消息队列。
     *
     * @return 控制消息队列
     */
    Queue<Envelope> controlQueue();

    /**
     * 返回普通消息队列。
     *
     * @return 普通消息队列
     */
    @Override
    Queue<Envelope> queue();

    @Override
    default void enqueue(ActorRef receiver, Envelope handle) {
        if (handle.message() instanceof ControlMessage) {
            controlQueue().add(handle);
        } else {
            queue().add(handle);
        }
    }

    @Override
    default Envelope dequeue() {
        Envelope controlMsg = controlQueue().poll();
        return controlMsg != null ? controlMsg : queue().poll();
    }

    @Override
    default int numberOfMessages() {
        return controlQueue().size() + queue().size();
    }

    @Override
    default boolean hasMessages() {
        return !(queue().isEmpty() && controlQueue().isEmpty());
    }
}
