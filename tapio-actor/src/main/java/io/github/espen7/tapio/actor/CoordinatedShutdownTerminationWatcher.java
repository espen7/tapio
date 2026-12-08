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
package io.github.espen7.tapio.actor;

import io.github.espen7.tapio.Done;
import io.github.espen7.tapio.annotation.InternalApi;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

/**
 * INTERNAL API：在 {@link CoordinatedShutdown} 阶段中统一监视目标 Actor 终止与超时的系统 Actor。
 */
@InternalApi
final class CoordinatedShutdownTerminationWatcher extends AbstractActorWithTimers {
    record Watch(ActorRef actor, Duration timeout, long deadlineNanos, CompletableFuture<Done> completionPromise) {
    }

    private record WatchedTimedOut(ActorRef actor, CompletableFuture<Done> completionPromise, Duration timeout) {
    }

    static Props props() {
        return Props.create(CoordinatedShutdownTerminationWatcher.class, CoordinatedShutdownTerminationWatcher::new);
    }

    private final Map<ActorRef, Set<CompletableFuture<Done>>> waitingForActor = new HashMap<>();
    private final Set<ActorRef> alreadySeenTerminated = new HashSet<>();

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Watch.class, this::onWatch)
                .match(Terminated.class, this::onTerminated)
                .match(WatchedTimedOut.class, this::onWatchedTimedOut)
                .build();
    }

    private void onWatch(Watch watch) {
        if (alreadySeenTerminated.contains(watch.actor())) {
            watch.completionPromise().complete(Done.done());
            return;
        }
        Set<CompletableFuture<Done>> waiting = waitingForActor.get(watch.actor());
        if (waiting == null) {
            getContext().watch(watch.actor());
            waiting = new HashSet<>();
            waitingForActor.put(watch.actor(), waiting);
        }
        waiting.add(watch.completionPromise());
        long remainingNanos = Math.max(0L, watch.deadlineNanos() - System.nanoTime());
        getTimers().startSingleTimer(
                watch.completionPromise(),
                new WatchedTimedOut(watch.actor(), watch.completionPromise(), watch.timeout()),
                Duration.ofNanos(remainingNanos));
    }

    private void onTerminated(Terminated terminated) {
        ActorRef actor = terminated.actor();
        Set<CompletableFuture<Done>> waiting = waitingForActor.remove(actor);
        if (waiting != null) {
            for (CompletableFuture<Done> promise : waiting) {
                if (promise.complete(Done.done())) {
                    getTimers().cancel(promise);
                }
            }
        }
        alreadySeenTerminated.add(actor);
    }

    private void onWatchedTimedOut(WatchedTimedOut timedOut) {
        if (!timedOut.completionPromise().isDone()) {
            timedOut.completionPromise().completeExceptionally(
                    new TimeoutException("Actor [" + timedOut.actor() + "] termination timed out after ["
                            + timedOut.timeout() + "] during coordinated shutdown"));
        }
    }
}
