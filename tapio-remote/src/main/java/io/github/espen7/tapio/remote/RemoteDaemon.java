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
package io.github.espen7.tapio.remote;

import io.github.espen7.tapio.actor.ActorIdentity;
import io.github.espen7.tapio.actor.ActorPath;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSelection;
import io.github.espen7.tapio.actor.ActorSelectionMessage;
import io.github.espen7.tapio.actor.ActorSystemImpl;
import io.github.espen7.tapio.actor.AddressTerminated;
import io.github.espen7.tapio.actor.Deploy;
import io.github.espen7.tapio.actor.EmptyLocalActorRef;
import io.github.espen7.tapio.actor.Identify;
import io.github.espen7.tapio.actor.InternalActorRef;
import io.github.espen7.tapio.actor.LocalScope;
import io.github.espen7.tapio.actor.Nobody;
import io.github.espen7.tapio.actor.SystemGuardian;
import io.github.espen7.tapio.actor.VirtualPathContainer;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.dispatch.sysmsg.DeathWatchNotification;
import io.github.espen7.tapio.dispatch.sysmsg.SystemMessage;
import io.github.espen7.tapio.dispatch.sysmsg.Watch;
import io.github.espen7.tapio.event.AddressTerminatedTopic;
import io.github.espen7.tapio.event.LoggingAdapter;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * INTERNAL API：位于 {@code /remote} 路径的系统守护虚拟容器，处理远程部署创建与系统消息路由。
 */
@InternalApi
public final class RemoteDaemon extends VirtualPathContainer {
    private final ActorSystemImpl system;
    private final InternalActorRef terminator;
    private final LoggingAdapter log;
    private final boolean untrustedMode;
    private final AtomicBoolean terminating = new AtomicBoolean(false);
    private final ConcurrentHashMap<ActorRef, Set<ActorRef>> parent2children = new ConcurrentHashMap<>();
    private final Set<ActorRef> pendingTerminations = ConcurrentHashMap.newKeySet();

    /**
     * 构造 {@link RemoteDaemon}。
     *
     * @param system 所属 {@link ActorSystemImpl}
     * @param path {@code /remote} 路径
     * @param parent root guardian
     * @param terminator 终止协调 Actor
     * @param log 日志适配器
     */
    public RemoteDaemon(
            ActorSystemImpl system,
            ActorPath path,
            InternalActorRef parent,
            InternalActorRef terminator,
            LoggingAdapter log) {
        this(system, path, parent, terminator, log, false);
    }

    /**
     * 构造 {@link RemoteDaemon}（支持指定 untrustedMode）。
     *
     * @param system 所属 {@link ActorSystemImpl}
     * @param path {@code /remote} 路径
     * @param parent root guardian
     * @param terminator 终止协调 Actor
     * @param log 日志适配器
     * @param untrustedMode 是否启用非信任模式
     */
    public RemoteDaemon(
            ActorSystemImpl system,
            ActorPath path,
            InternalActorRef parent,
            InternalActorRef terminator,
            LoggingAdapter log,
            boolean untrustedMode) {
        super(system.provider(), path, parent, log);
        this.system = system;
        this.terminator = terminator;
        this.log = log;
        this.untrustedMode = untrustedMode;
    }

    @Override
    public void sendSystemMessage(SystemMessage message) {
        if (message instanceof Watch w) {
            w.watchee.sendSystemMessage(w);
        } else if (message instanceof DeathWatchNotification dwn) {
            handleChildTerminated(dwn.actor);
        }
    }

    @Override
    public void tell(Object message, ActorRef sender) {
        if (message instanceof DaemonMsgCreate dmc) {
            handleDaemonMsgCreate(dmc);
        } else if (message instanceof AddressTerminated at) {
            handleAddressTerminated(at.address());
        } else if (message instanceof ActorSelectionMessage sel) {
            ActorSelection.deliverSelection(this, sender, sel);
        } else if (message instanceof Identify id) {
            sender.tell(new ActorIdentity(id.messageId(), Optional.of(this)), this);
        } else if (message == SystemGuardian.TerminationHook.INSTANCE) {
            handleTerminationHook();
        } else {
            super.tell(message, sender);
        }
    }

    private void handleDaemonMsgCreate(DaemonMsgCreate msg) {
        if (terminating.get()) {
            return;
        }
        if (untrustedMode) {
            log.debug("Dropping DaemonMsgCreate in untrusted-mode for [{}]", msg.path());
            return;
        }
        if (!(msg.supervisor() instanceof InternalActorRef supervisor)) {
            return;
        }
        ActorPath targetPath;
        try {
            targetPath = ActorPath.fromString(msg.path());
        } catch (java.net.MalformedURLException e) {
            throw new IllegalArgumentException("Invalid remote actor path [" + msg.path() + "]", e);
        }
        Deploy localDeploy = new Deploy(
                msg.deploy().path(),
                LocalScope.INSTANCE,
                msg.deploy().dispatcher(),
                msg.deploy().mailbox());
        InternalActorRef child = system.provider().actorOf(
                system,
                msg.props(),
                supervisor,
                targetPath,
                false,
                Optional.of(localDeploy),
                true,
                false);
        String key = relativeKey(targetPath);
        addChild(key, child);
        Set<ActorRef> children = parent2children.computeIfAbsent(supervisor, ignored -> {
            AddressTerminatedTopic.INSTANCE.get(system).subscribe(this);
            return ConcurrentHashMap.newKeySet();
        });
        children.add(child);
        child.sendSystemMessage(new Watch(child, this));
        child.start();
    }

    private void handleChildTerminated(ActorRef child) {
        String key = relativeKey(child.path());
        removeChild(key);
        parent2children.forEach((parentRef, children) -> {
            children.remove(child);
            if (children.isEmpty()) {
                parent2children.remove(parentRef, children);
            }
        });
        if (parent2children.isEmpty()) {
            AddressTerminatedTopic.INSTANCE.get(system).unsubscribe(this);
        }
        if (pendingTerminations.remove(child) && pendingTerminations.isEmpty() && terminating.get()) {
            terminator.tell(SystemGuardian.TerminationHookDone.INSTANCE, this);
        }
    }

    private void handleAddressTerminated(io.github.espen7.tapio.actor.Address address) {
        parent2children.forEach((parentRef, children) -> {
            if (address.equals(parentRef.path().address())) {
                for (ActorRef child : new ArrayList<>(children)) {
                    ((InternalActorRef) child).stop();
                }
            }
        });
    }

    private void handleTerminationHook() {
        terminating.set(true);
        List<ActorRef> active = new ArrayList<>();
        parent2children.forEach((parentRef, children) -> active.addAll(children));
        if (active.isEmpty()) {
            terminator.tell(SystemGuardian.TerminationHookDone.INSTANCE, this);
            return;
        }
        pendingTerminations.addAll(active);
        for (ActorRef child : active) {
            ((InternalActorRef) child).stop();
        }
    }

    private String relativeKey(ActorPath targetPath) {
        List<String> elems = targetPath.elements();
        if (elems.size() > 1 && "remote".equals(elems.getFirst())) {
            return String.join("/", elems.subList(1, elems.size()));
        }
        return targetPath.name();
    }

    @Override
    public InternalActorRef getChild(Iterator<String> names) {
        if (!names.hasNext()) {
            return this;
        }
        List<String> parts = new ArrayList<>();
        while (names.hasNext()) {
            String next = names.next();
            if (!next.isEmpty()) {
                parts.add(next);
            }
        }
        if (parts.isEmpty()) {
            return this;
        }
        for (int len = parts.size(); len >= 1; len--) {
            String key = String.join("/", parts.subList(0, len));
            InternalActorRef child = getChild(key);
            if (child != Nobody.INSTANCE) {
                return len == parts.size() ? child : child.getChild(parts.subList(len, parts.size()).iterator());
            }
        }
        ActorPath missingPath = path();
        for (String p : parts) {
            missingPath = missingPath.child(p);
        }
        return new EmptyLocalActorRef(provider(), missingPath, system.eventStream());
    }
}
