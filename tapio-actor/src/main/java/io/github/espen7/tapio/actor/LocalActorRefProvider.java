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

import io.github.espen7.tapio.ConfigurationException;
import io.github.espen7.tapio.actor.SystemGuardian.RegisterTerminationHook;
import io.github.espen7.tapio.actor.SystemGuardian.TerminationHook;
import io.github.espen7.tapio.actor.SystemGuardian.TerminationHookDone;
import io.github.espen7.tapio.dispatch.Dispatchers;
import io.github.espen7.tapio.dispatch.MailboxType;
import io.github.espen7.tapio.dispatch.Mailboxes;
import io.github.espen7.tapio.dispatch.MessageDispatcher;
import io.github.espen7.tapio.dispatch.RequiresMessageQueue;
import io.github.espen7.tapio.dispatch.UnboundedMessageQueueSemantics;
import io.github.espen7.tapio.dispatch.sysmsg.DeathWatchNotification;
import io.github.espen7.tapio.dispatch.sysmsg.Failed;
import io.github.espen7.tapio.dispatch.sysmsg.Supervise;
import io.github.espen7.tapio.dispatch.sysmsg.SystemMessage;
import io.github.espen7.tapio.dispatch.sysmsg.Watch;
import io.github.espen7.tapio.event.Logging;
import io.github.espen7.tapio.event.LoggingAdapter;
import io.github.espen7.tapio.japi.pf.PartialFunction;
import io.github.espen7.tapio.japi.pf.ReceiveBuilder;
import io.github.espen7.tapio.serialization.Serialization;
import io.github.espen7.tapio.util.Helpers;

import java.lang.reflect.InvocationTargetException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 本地 ActorRefProvider。
 *
 * <p>Provider 管理本地 guardian、引用、地址和部署配置，并按调用方分配的 ActorPath 创建引用。</p>
 */
public class LocalActorRefProvider extends ActorRefProvider {
    private final ActorSystemImpl system;
    private final Deployer deployer;
    private final LoggingAdapter log;
    private final LoggingAdapter logDeser;
    private final long systemUid = ThreadLocalRandom.current().nextLong();
    private final ActorPath rootPath;
    private final InternalActorRef theOneWhoWalksTheBubblesOfSpaceTime;
    private LocalActorRef rootGuardian;
    private LocalActorRef guardian;
    private LocalActorRef systemGuardian;
    private final DeadLetterActorRef deadLetters;
    private final IgnoreActorRef ignoreRef;
    private final CompletableFuture<Terminated> terminationPromise = new CompletableFuture<>();
    private final AtomicLong tempNumber = new AtomicLong();
    private final ActorPath tempNode;
    private VirtualPathContainer tempContainer;
    private final java.util.concurrent.atomic.AtomicReference<java.util.Map<String, InternalActorRef>> extraNames =
            new java.util.concurrent.atomic.AtomicReference<>(java.util.Map.of());
    private Serialization.Information serializationInformationCache;

    /**
     * 创建本地 Provider、根路径和内部引用。ActorSystem 发布 Provider 后再启动 guardian。
     *
     * @param system 此 Provider 所属的 ActorSystem
     */
    public LocalActorRefProvider(ActorSystemImpl system) {
        this.system = system;
        this.deployer = new Deployer(system.settings());
        this.rootPath = new RootActorPath(new Address(ActorPath.Scheme, system.name()));
        this.log = Logging.getLogger(system, LocalActorRefProvider.class.getSimpleName(),
                LocalActorRefProvider.class);
        this.logDeser = Logging.getLogger(system, getClass().getName() + ".Deserialization",
                LocalActorRefProvider.class);
        this.deadLetters = new DeadLetterActorRef(this, rootPath.child("deadLetters"), system.eventStream());
        this.ignoreRef = new IgnoreActorRef(this);
        this.tempNode = rootPath.child("temp");
        this.theOneWhoWalksTheBubblesOfSpaceTime = new MinimalActorRef() {
            private final CompletableFuture<Terminated> causeOfTermination = new CompletableFuture<>();
            private final ActorPath path = rootPath.child("bubble-walker");

            @Override
            public ActorPath path() {
                return path;
            }

            @Override
            public ActorRefProvider provider() {
                return LocalActorRefProvider.this;
            }

            @Override
            public boolean isTerminated() {
                return causeOfTermination.isDone();
            }

            @Override
            public void stop() {
                causeOfTermination.complete(new Terminated(rootGuardian, true, true));
                causeOfTermination.whenComplete((terminated, failure) -> {
                    if (failure == null) terminationPromise.complete(terminated);
                    else terminationPromise.completeExceptionally(failure);
                });
            }

            @Override
            public void tell(Object message, ActorRef sender) {
                if (isTerminated()) return;
                if (message == null) throw new InvalidMessageException("Message is null");
                log.error("{} received unexpected message [{}]", this, message);
            }

            @Override
            public void sendSystemMessage(SystemMessage message) {
                if (isTerminated()) return;
                if (message instanceof Failed failed) {
                    log.error(failed.cause, "guardian {} failed, shutting down!", failed.child);
                    causeOfTermination.completeExceptionally(failed.cause);
                    ((InternalActorRef) failed.child).stop();
                } else if (message instanceof DeathWatchNotification) {
                    stop();
                } else if (!(message instanceof Supervise)) {
                    log.error("{} received unexpected system message [{}]", this, message);
                }
            }
        };
    }

    @Override
    @io.github.espen7.tapio.annotation.InternalApi
    public void init(ActorSystemImpl system) {
        this.rootGuardian = new LocalActorRef(system, Props.create(Guardian.class, rootGuardianStrategy()),
                system.dispatchers().internalDispatcher(), system.mailboxes().lookup(Mailboxes.DefaultMailboxId),
                theOneWhoWalksTheBubblesOfSpaceTime, rootPath) {
            @Override
            public InternalActorRef getParent() {
                return this;
            }

            @Override
            InternalActorRef getSingleChild(String name) {
                return switch (name) {
                    case "temp" -> tempContainer;
                    case "deadLetters" -> (InternalActorRef) system.provider().deadLetters();
                    default -> {
                        InternalActorRef extra = extraNames.get().get(name);
                        yield extra != null ? extra : super.getSingleChild(name);
                    }
                };
            }
        };
        this.tempContainer = new VirtualPathContainer(system.provider(), tempNode, rootGuardian, log);
        rootGuardian.start();
        ActorCell cell = rootGuardian.underlying();
        MailboxType defaultMailbox = system.mailboxes().lookup(Mailboxes.DefaultMailboxId);

        cell.reserveChild("user");
        Props userProps;
        MessageDispatcher userDispatcher;
        MailboxType userMailbox;
        if (system.guardianProps().isPresent()) {
            userProps = system.guardianProps().get();
            String dispatcherId = Deploy.DispatcherSameAsParent.equals(userProps.deploy().dispatcher())
                    ? Dispatchers.DefaultDispatcherId : userProps.dispatcher();
            userDispatcher = system.dispatchers().lookup(dispatcherId);
            userMailbox = system.mailboxes().lookup(userProps.mailbox());
        } else {
            userProps = Props.create(Guardian.class, guardianSupervisorStrategy(system));
            userDispatcher = system.dispatchers().internalDispatcher();
            userMailbox = defaultMailbox;
        }
        guardian = new LocalActorRef(system, userProps, userDispatcher, userMailbox, rootGuardian,
                rootPath.child("user"));
        cell.initChild(guardian);
        guardian.start();

        cell.reserveChild("system");
        systemGuardian = new LocalActorRef(system, Props.create(SystemGuardian.class, systemGuardianStrategy(), guardian),
                system.dispatchers().internalDispatcher(), defaultMailbox, rootGuardian,
                rootPath.child("system"));
        cell.initChild(systemGuardian);
        systemGuardian.start();

        systemGuardian.sendSystemMessage(new Watch(guardian, systemGuardian));
        rootGuardian.sendSystemMessage(new Watch(systemGuardian, rootGuardian));
        system.eventStream().startDefaultLoggers(system);
    }

    private SupervisorStrategy guardianSupervisorStrategy(ActorSystemImpl system) {
        String className = system.settings().SupervisorStrategyClass;
        try {
            return system.dynamicAccess()
                    .createInstanceFor(className, SupervisorStrategyConfigurator.class, java.util.List.of())
                    .create();
        } catch (Throwable error) {
            ActorCell.<RuntimeException>throwUnchecked(error);
            return null;
        }
    }

    private SupervisorStrategy rootGuardianStrategy() {
        return new OneForOneStrategy(error -> {
            log.error(error, "guardian failed, shutting down system");
            return SupervisorStrategy.Directive.Stop;
        });
    }

    @Override
    public CompletionStage<Terminated> terminationFuture() {
        return terminationPromise.minimalCompletionStage();
    }

    /**
     * 创建 LocalActorRef，并在其 Mailbox 中放入 Create。
     *
     * <p>按上游顺序先应用部署配置覆盖 Props，再校验并查找 Dispatcher，
     * 最后按选定 Dispatcher 的配置选择 mailbox type。所有配置错误都在创建
     * 引用前以 {@link ConfigurationException} 抛出。</p>
     */
    @Override
    @io.github.espen7.tapio.annotation.InternalApi
    public InternalActorRef actorOf(ActorSystemImpl system, Props props, InternalActorRef supervisor,
                              ActorPath path, boolean systemService, Optional<Deploy> deploy,
                              boolean lookupDeploy, boolean async) {
        Props props2 = resolveProps(props, supervisor, lookupDeploy ? deployer.lookup(path) : deploy);

        if (!system.dispatchers().hasDispatcher(props2.dispatcher()))
            throw new ConfigurationException(
                    "Dispatcher [" + props2.dispatcher() + "] not configured for path " + path);
        try {
            MessageDispatcher dispatcher = system.dispatchers().lookup(props2.dispatcher());
            MailboxType mailboxType = system.mailboxes().getMailboxType(props2,
                    dispatcher.configurator().config());
            if (async) {
                return new RepointableActorRef(system, props2, dispatcher, mailboxType, supervisor, path)
                        .initialize(true);
            }
            return new LocalActorRef(system, props2, dispatcher, mailboxType, supervisor, path);
        } catch (Throwable error) {
            if (!io.github.espen7.tapio.util.NonFatal.apply(error)) {
                ActorCell.<RuntimeException>throwUnchecked(error);
            }
            throw new ConfigurationException(
                    "configuration problem while creating [" + path + "] with dispatcher ["
                            + props2.dispatcher() + "] and mailbox [" + props2.mailbox() + "]", error);
        }
    }

    private Props resolveProps(Props props, InternalActorRef supervisor, Optional<Deploy> deploy) {
        String parentDispatcher = supervisor instanceof ActorRefWithCell withCell
                && withCell.underlying().props() != null
                ? withCell.underlying().props().dispatcher() : Deploy.NoDispatcherGiven;
        if (deploy.isPresent()) {
            Deploy d = deploy.get();
            String dispatcher = d.dispatcher();
            String mailbox = d.mailbox();
            if (Deploy.NoDispatcherGiven.equals(dispatcher) && Deploy.NoMailboxGiven.equals(mailbox)) {
                return props;
            } else if (Deploy.DispatcherSameAsParent.equals(dispatcher) && Deploy.NoMailboxGiven.equals(mailbox)) {
                return props.withDispatcher(parentDispatcher);
            } else if (Deploy.NoMailboxGiven.equals(mailbox)) {
                return props.withDispatcher(dispatcher);
            } else if (Deploy.NoDispatcherGiven.equals(dispatcher)) {
                return props.withMailbox(mailbox);
            } else if (Deploy.DispatcherSameAsParent.equals(dispatcher)) {
                return props.withDispatcher(parentDispatcher).withMailbox(mailbox);
            }
            return props.withDispatcher(dispatcher).withMailbox(mailbox);
        }
        if (Deploy.DispatcherSameAsParent.equals(props.deploy().dispatcher())) {
            return props.withDispatcher(parentDispatcher);
        }
        return props;
    }

    @Override
    public LocalActorRef rootGuardian() {
        return rootGuardian;
    }

    @Override
    public ActorRef rootGuardianAt(Address address) {
        return getDefaultAddress().equals(address) ? rootGuardian : deadLetters;
    }

    @Override
    public LocalActorRef guardian() {
        return guardian;
    }

    @Override
    public LocalActorRef systemGuardian() {
        return systemGuardian;
    }

    @Override
    public ActorPath rootPath() {
        return rootPath;
    }

    @Override
    public ActorSystem.Settings settings() {
        return system.settings();
    }

    @Override
    public Deployer deployer() {
        return deployer;
    }

    @Override
    public ActorRef deadLetters() {
        return deadLetters;
    }

    @Override
    @io.github.espen7.tapio.annotation.InternalApi
    public ActorRef ignoreRef() {
        return ignoreRef;
    }

    @Override
    public ActorRef resolveActorRef(String path) {
        URI uri;
        try {
            uri = new URI(path);
        } catch (URISyntaxException invalidPath) {
            uri = null;
        }
        Address addr = uri != null ? ActorPath.address(uri) : null;
        if (addr != null && rootPath.equals(new RootActorPath(addr))) {
            String rawPath = uri.getRawPath();
            String fragment = uri.getRawFragment();
            if (fragment != null) rawPath += "#" + fragment;
            List<String> pathElements = rawPath.startsWith("/")
                    ? Arrays.asList(rawPath.substring(1).split("/", -1)) : List.of();
            return resolveActorRef(rootGuardian, pathElements);
        }
        logDeser.debug("Resolve (deserialization) of unknown (invalid) path [{}], using deadLetters.", path);
        return deadLetters;
    }

    @Override
    public ActorRef resolveActorRef(ActorPath path) {
        if (rootPath.equals(path.root())) return resolveActorRef(rootGuardian, path.elements());
        logDeser.debug("Resolve (deserialization) of foreign path [{}] doesn't match root path [{}], using deadLetters.",
                path, rootPath);
        return deadLetters;
    }

    @io.github.espen7.tapio.annotation.InternalApi
    public InternalActorRef resolveActorRef(InternalActorRef ref, List<String> pathElements) {
        if (pathElements.isEmpty()) {
            logDeser.debug("Resolve (deserialization) of empty path doesn't match an active actor, using deadLetters.");
            return deadLetters;
        }
        InternalActorRef resolved = ref.getChild(pathElements.iterator());
        if (resolved != null && resolved != Nobody.INSTANCE) return resolved;
        if (log.isDebugEnabled()) {
            logDeser.debug("Resolve (deserialization) of path [{}] doesn't match an active actor. "
                    + "It has probably been stopped, using deadLetters.", String.join("/", pathElements));
        }
        ActorPath path = ref.path();
        for (String element : pathElements) {
            int separator = element.indexOf('#');
            path = separator < 0 ? new ChildActorPath(path, element, ActorPath.UndefinedUid)
                    : new ChildActorPath(path, element.substring(0, separator),
                            Integer.parseInt(element.substring(separator + 1)));
        }
        return new EmptyLocalActorRef(system.provider(), path, system.eventStream());
    }

    @Override
    public Optional<Address> getExternalAddressFor(Address address) {
        return getDefaultAddress().equals(address) ? Optional.of(address) : Optional.empty();
    }

    @Override
    public Address getDefaultAddress() {
        return rootPath.address();
    }

    @Override
    @io.github.espen7.tapio.annotation.InternalApi
    public Serialization.Information serializationInformation() {
        Serialization.Information cached = serializationInformationCache;
        if (cached != null) return cached;
        if (system.provider() != this) throw new IllegalStateException("Too early access of serializationInformation");
        Serialization.Information information = new Serialization.Information(rootPath.address(), system);
        serializationInformationCache = information;
        return information;
    }

    @Override
    @io.github.espen7.tapio.annotation.InternalApi
    public String addressString() {
        return getDefaultAddress().toString();
    }

    @Override
    @io.github.espen7.tapio.annotation.InternalApi
    public long systemUid() {
        return systemUid;
    }

    @Override
    public Scheduler scheduler() {
        return system.scheduler();
    }

    @Override
    public ActorPath tempPath(String prefix) {
        StringBuilder name = new StringBuilder(prefix).append('$');
        return tempNode.child(Helpers.base64(tempNumber.getAndIncrement(), name));
    }

    @Override
    public InternalActorRef tempContainer() {
        return tempContainer;
    }

    @Override
    public void registerTempActor(InternalActorRef actorRef, ActorPath path) {
        assert path.parent() == tempNode : "cannot registerTempActor() with anything not obtained from tempPath()";
        tempContainer.addChild(path.name(), actorRef);
    }

    @Override
    public void unregisterTempActor(ActorPath path) {
        assert path.parent() == tempNode : "cannot unregisterTempActor() with anything not obtained from tempPath()";
        tempContainer.removeChild(path.name());
    }

    /**
     * INTERNAL API：在 rootGuardian 下注册额外的命名引用（如 {@code remote} 守护容器）。
     *
     * @param extras 要注册的名称到引用映射
     */
    @io.github.espen7.tapio.annotation.InternalApi
    public void registerExtraNames(java.util.Map<String, InternalActorRef> extras) {
        if (extras == null || extras.isEmpty()) return;
        for (; ; ) {
            java.util.Map<String, InternalActorRef> current = extraNames.get();
            java.util.Map<String, InternalActorRef> next = new java.util.HashMap<>(current);
            next.putAll(extras);
            if (extraNames.compareAndSet(current, java.util.Map.copyOf(next))) return;
        }
    }

    private static class Guardian extends Actor implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {
        private final SupervisorStrategy supervisorStrategy;

        private Guardian(SupervisorStrategy supervisorStrategy) {
            this.supervisorStrategy = supervisorStrategy;
        }

        @Override
        public SupervisorStrategy supervisorStrategy() {
            return supervisorStrategy;
        }

        @Override
        public void preRestart(Throwable reason, Optional<Object> message) {
        }

        @Override
        public PartialFunction<Object, Void> receive() {
            return ReceiveBuilder.create()
                    .match(Terminated.class, ignored -> context.stop(self))
                    .match(StopChild.class, stop -> context.stop(stop.child()))
                    .build().onMessage();
        }
    }

    protected SupervisorStrategy systemGuardianStrategy() {
        return SupervisorStrategy.defaultStrategy;
    }

    private static class SystemGuardian extends Actor implements RequiresMessageQueue<UnboundedMessageQueueSemantics> {
        private final SupervisorStrategy supervisorStrategy;
        private final ActorRef guardian;
        private Set<ActorRef> terminationHooks = Set.of();

        private SystemGuardian(SupervisorStrategy supervisorStrategy, ActorRef guardian) {
            this.supervisorStrategy = supervisorStrategy;
            this.guardian = guardian;
        }

        @Override
        public SupervisorStrategy supervisorStrategy() {
            return supervisorStrategy;
        }

        @Override
        public void preRestart(Throwable reason, java.util.Optional<Object> message) {
        }

        @Override
        public PartialFunction<Object, Void> receive() {
            return ReceiveBuilder.create()
                    .match(Terminated.class, terminated -> terminated.actor().equals(guardian), terminated -> {
                        context.become(terminating());
                        for (ActorRef hook : terminationHooks) hook.tell(TerminationHook.INSTANCE, self);
                        stopWhenAllTerminationHooksDone();
                    })
                    .match(Terminated.class, terminated -> {
                        Set<ActorRef> updated = new HashSet<>(terminationHooks);
                        updated.remove(terminated.actor());
                        terminationHooks = Set.copyOf(updated);
                    })
                    .match(StopChild.class, stop -> context.stop(stop.child()))
                    .match(RegisterTerminationHook.class, register -> !sender().equals(context.system().deadLetters()),
                            register -> {
                                Set<ActorRef> updated = new HashSet<>(terminationHooks);
                                updated.add(sender());
                                terminationHooks = Set.copyOf(updated);
                                context.watch(sender());
                            })
                    .build().onMessage();
        }

        private PartialFunction<Object, Void> terminating() {
            return ReceiveBuilder.create()
                    .match(Terminated.class, terminated -> stopWhenAllTerminationHooksDone(terminated.actor()))
                    .match(TerminationHookDone.class, ignored -> stopWhenAllTerminationHooksDone(sender()))
                    .build().onMessage();
        }

        private void stopWhenAllTerminationHooksDone(ActorRef remove) {
            Set<ActorRef> updated = new HashSet<>(terminationHooks);
            updated.remove(remove);
            terminationHooks = Set.copyOf(updated);
            stopWhenAllTerminationHooksDone();
        }

        private void stopWhenAllTerminationHooksDone() {
            if (terminationHooks.isEmpty()) {
                context.system().eventStream().stopDefaultLoggers(context.system());
                context.stop(self);
            }
        }
    }
}
