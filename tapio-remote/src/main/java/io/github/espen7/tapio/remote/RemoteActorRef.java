/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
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

import io.github.espen7.tapio.actor.ActorPath;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.InternalActorRef;
import io.github.espen7.tapio.actor.InvalidMessageException;
import io.github.espen7.tapio.actor.MinimalActorRef;
import io.github.espen7.tapio.actor.Nobody;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.sysmsg.Recreate;
import io.github.espen7.tapio.dispatch.sysmsg.Resume;
import io.github.espen7.tapio.dispatch.sysmsg.Suspend;
import io.github.espen7.tapio.dispatch.sysmsg.SystemMessage;
import io.github.espen7.tapio.dispatch.sysmsg.Terminate;
import io.github.espen7.tapio.dispatch.sysmsg.Unwatch;
import io.github.espen7.tapio.dispatch.sysmsg.Watch;
import io.github.espen7.tapio.event.Error;
import io.github.espen7.tapio.util.NonFatal;

import java.io.Serial;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * INTERNAL API：指向远端节点上 Actor 的 {@link ActorRef} 实现。
 */
@InternalApi
public class RemoteActorRef extends MinimalActorRef {
    @Serial
    private static final long serialVersionUID = 1L;

    private final RemoteTransport remote;
    private final Address localAddressToUse;
    private final ActorPath path;
    private final InternalActorRef parent;
    private final Optional<Props> props;
    private final Optional<Deploy> deploy;
    private volatile boolean cachedIsTerminated = false;

    /**
     * 构造远端 ActorRef。
     *
     * @param remote 远程传输层
     * @param localAddressToUse 用于联系该远端的本地地址
     * @param path 远端 ActorPath
     * @param parent 父级引用
     */
    public RemoteActorRef(
            RemoteTransport remote,
            Address localAddressToUse,
            ActorPath path,
            InternalActorRef parent) {
        this(remote, localAddressToUse, path, parent, Optional.empty(), Optional.empty());
    }

    /**
     * 构造支持远程部署的远端 ActorRef。
     *
     * @param remote 远程传输层
     * @param localAddressToUse 用于联系该远端的本地地址
     * @param path 远端 ActorPath
     * @param parent 父级引用
     * @param props 可选远程部署 Props
     * @param deploy 可选远程部署配置
     */
    RemoteActorRef(
            RemoteTransport remote,
            Address localAddressToUse,
            ActorPath path,
            InternalActorRef parent,
            Optional<Props> props,
            Optional<Deploy> deploy) {
        this.remote = Objects.requireNonNull(remote, "remote");
        this.localAddressToUse = Objects.requireNonNull(localAddressToUse, "localAddressToUse");
        this.path = Objects.requireNonNull(path, "path");
        this.parent = parent;
        this.props = Objects.requireNonNull(props, "props");
        this.deploy = Objects.requireNonNull(deploy, "deploy");
        if (path.address().hasLocalScope()) {
            throw new IllegalArgumentException("Unexpected local address in RemoteActorRef [" + this + "]");
        }
    }

    /**
     * 返回用于联系该远端的本地地址。
     *
     * @return 本地地址
     */
    public Address localAddressToUse() {
        return localAddressToUse;
    }

    @Override
    public ActorPath path() {
        return path;
    }

    @Override
    public RemoteActorRefProvider provider() {
        return remote.provider;
    }

    @Override
    public InternalActorRef getParent() {
        return parent;
    }

    @Override
    public boolean isLocal() {
        return false;
    }

    @Override
    public InternalActorRef getChild(Iterator<String> names) {
        if (!names.hasNext()) {
            return this;
        }
        String first = names.next();
        if ("..".equals(first)) {
            return parent.getChild(names);
        }
        List<String> rest = new ArrayList<>();
        rest.add(first);
        while (names.hasNext()) {
            rest.add(names.next());
        }
        ActorPath childPath = path;
        for (String element : rest) {
            if (!element.isEmpty()) {
                childPath = childPath.child(element);
            }
        }
        return new RemoteActorRef(remote, localAddressToUse, childPath, Nobody.INSTANCE);
    }

    /**
     * 判断给定 Watch/Unwatch 系统消息是否应由本地 {@link RemoteWatcher} 拦截。
     *
     * @param watchee 被观察引用
     * @param watcher 观察者引用
     * @return 应拦截时返回 {@code true}
     */
    public boolean isWatchIntercepted(ActorRef watchee, ActorRef watcher) {
        ActorRef rw = provider().remoteWatcher();
        return rw != null && !watcher.equals(rw) && watchee.equals(this);
    }

    @Override
    public void sendSystemMessage(SystemMessage message) {
        try {
            if (message instanceof Watch watch) {
                ActorRef rw = provider().remoteWatcher();
                if (isWatchIntercepted(watch.watchee, watch.watcher)) {
                    rw.tell(new RemoteWatcher.WatchRemote((InternalActorRef) watch.watchee,
                            (InternalActorRef) watch.watcher), ActorRef.noSender);
                } else if (rw != null) {
                    remote.send(message, ActorRef.noSender, this);
                } else {
                    provider().warnIfUnsafeDeathwatchWithoutCluster(
                            (InternalActorRef) watch.watchee, (InternalActorRef) watch.watcher, "Watch");
                }
            } else if (message instanceof Unwatch unwatch) {
                ActorRef rw = provider().remoteWatcher();
                if (isWatchIntercepted(unwatch.watchee, unwatch.watcher)) {
                    rw.tell(new RemoteWatcher.UnwatchRemote((InternalActorRef) unwatch.watchee,
                            (InternalActorRef) unwatch.watcher), ActorRef.noSender);
                } else if (rw != null) {
                    remote.send(message, ActorRef.noSender, this);
                }
            } else {
                remote.send(message, ActorRef.noSender, this);
            }
        } catch (Throwable error) {
            handleException(error, message, ActorRef.noSender);
        }
    }

    @Override
    public void tell(Object message, ActorRef sender) {
        if (message == null) {
            throw new InvalidMessageException("Message is null");
        }
        try {
            remote.send(message, sender, this);
        } catch (Throwable error) {
            handleException(error, message, sender);
        }
    }

    private void handleException(Throwable error, Object message, ActorRef sender) {
        if (error instanceof InterruptedException) {
            remote.system.eventStream().publish(new Error(error, path.toString(), getClass(),
                    "interrupted during message send"));
            remote.system.deadLetters().tell(message, sender);
            Thread.currentThread().interrupt();
            return;
        }
        if (NonFatal.apply(error)) {
            remote.system.eventStream().publish(new Error(error, path.toString(), getClass(),
                    "swallowing exception during message send"));
            remote.system.deadLetters().tell(message, sender);
            return;
        }
        io.github.espen7.tapio.actor.ActorCell.throwUnchecked(error);
    }

    @Override
    public void start() {
        if (props.isPresent() && deploy.isPresent()) {
            provider().useActorOnNode(this, props.get(), deploy.get(), parent);
        }
    }

    @Override
    public void suspend() {
        sendSystemMessage(new Suspend());
    }

    @Override
    public void resume(Throwable causedByFailure) {
        sendSystemMessage(new Resume(causedByFailure));
    }

    @Override
    public void restart(Throwable cause) {
        sendSystemMessage(new Recreate(cause));
    }

    @Override
    public void stop() {
        sendSystemMessage(new Terminate());
    }

    @Override
    public boolean isTerminated() {
        return cachedIsTerminated;
    }

    void markTerminated() {
        this.cachedIsTerminated = true;
    }
}
