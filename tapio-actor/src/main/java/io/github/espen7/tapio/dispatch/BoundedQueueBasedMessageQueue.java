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

import io.github.espen7.tapio.actor.ActorCell;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.DeadLetter;
import io.github.espen7.tapio.actor.InternalActorRef;

import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * 结合 {@link QueueBasedMessageQueue} 与 {@link BoundedMessageQueueSemantics} 的有界队列接口。
 */
public interface BoundedQueueBasedMessageQueue extends QueueBasedMessageQueue, BoundedMessageQueueSemantics {

    @Override
    BlockingQueue<Envelope> queue();

    @Override
    default void enqueue(ActorRef receiver, Envelope handle) {
        Duration timeout = pushTimeOut();
        try {
            if (!timeout.isNegative()) {
                if (!queue().offer(handle, timeout.toNanos(), TimeUnit.NANOSECONDS)) {
                    ((InternalActorRef) receiver).provider().deadLetters()
                            .tell(new DeadLetter(handle.message(), handle.sender(), receiver), handle.sender());
                }
            } else {
                queue().put(handle);
            }
        } catch (InterruptedException interrupted) {
            ActorCell.throwUnchecked(interrupted);
        }
    }

    @Override
    default Envelope dequeue() {
        return queue().poll();
    }
}
