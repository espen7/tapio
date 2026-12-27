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

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.ConfigurationException;
import io.github.espen7.tapio.Done;
import io.github.espen7.tapio.actor.setup.ActorSystemSetup;
import io.github.espen7.tapio.dispatch.MessageDispatcher;
import io.github.espen7.tapio.dispatch.Dispatchers;
import io.github.espen7.tapio.dispatch.Mailboxes;
import io.github.espen7.tapio.dispatch.MonitorableThreadFactory;
import io.github.espen7.tapio.dispatch.sysmsg.SystemMessage;
import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.event.EventStream;
import io.github.espen7.tapio.event.Logging;
import io.github.espen7.tapio.event.LoggingAdapter;
import io.github.espen7.tapio.event.LoggingFilter;
import io.github.espen7.tapio.event.DeadLetterListener;
import io.github.espen7.tapio.util.NonFatal;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * ActorSystem 的本地实现。
 *
 * <p>先创建 Settings、EventStream、Log 和 Scheduler，再创建 Dispatchers、Mailboxes 与
 * 默认 Dispatcher。Provider 在全部 runtime 组件就绪后启动 root guardian，并在其下注册
 * user guardian 和 system guardian。关闭时从 user guardian 开始。</p>
 */
@InternalApi
public class ActorSystemImpl extends ExtendedActorSystem {

    private static final String ACTOR_NAME_PATTERN = "^[a-zA-Z0-9][a-zA-Z0-9-_]*$";

    /** ActorSystem 的逻辑名称，同时用于生成 ActorPath 和线程名称。 */
    private final String name;
    /** 保存合并后的系统配置和值已解析的 runtime 设置。 */
    private final Settings settings;
    /** 用于加载与实例化可配置组件的反射访问入口。 */
    private final DynamicAccess dynamicAccess;
    /** 已注册的扩展实例（初始化期间暂存 CountDownLatch，失败时暂存 Throwable）。 */
    private final ConcurrentHashMap<ExtensionId<?>, Object> extensions = new ConcurrentHashMap<>();
    /** 根据配置创建并管理此系统的 Dispatcher。 */
    private final Dispatchers dispatchers;
    /** 按配置、Props 和 requirement 选择 mailbox type 的注册表。 */
    private final Mailboxes mailboxes;
    /** 负责提交 Actor mailbox 任务的共享 Dispatcher。 */
    private final MessageDispatcher dispatcher;
    /** 负责一次性调度和关闭阶段定时任务的共享 Scheduler。 */
    private final Scheduler scheduler;
    /** Scheduler 和 Dispatcher 共用的基础线程工厂。 */
    private final MonitorableThreadFactory threadFactory;
    /** 当前系统的 EventStream，承载日志和 dead-letter 事件。 */
    private final EventStream eventStream;
    /** 绑定系统 source 的 LoggingAdapter。 */
    private final LoggingAdapter log;
    /** 当前系统的日志过滤器。 */
    private final LoggingFilter logFilter;
    /** 创建本地或远程 ActorRef、guardian 和临时引用的 Provider。 */
    private final ActorRefProvider provider;
    /** 系统级 dead-letter listener；关闭期间可按配置保留或停止。 */
    private volatile ActorRef logDeadLetterListener;
    /** 管理阶段化关闭任务和 JVM shutdown hook。 */
    private final CoordinatedShutdown coordinatedShutdown;
    /** 自定义 user guardian Props；为空时使用内置 Guardian。 */
    private final Optional<Props> guardianProps;
    /** ActorSystem 完成终止时完成的通知。 */
    private final CompletableFuture<Terminated> whenTerminated = new CompletableFuture<>();
    /** 按后进先出（LIFO）顺序串联终止回调的头指针；为 null 表示系统已终止。 */
    private final java.util.concurrent.atomic.AtomicReference<CompletableFuture<Terminated>> terminationCallbacksRef =
            new java.util.concurrent.atomic.AtomicReference<>(whenTerminated);

    /**
     * 创建本地 ActorSystem。
     *
     * @param name system name
     * @throws IllegalArgumentException 当名称不符合 Pekko 命名规则时
     */
    public ActorSystemImpl(String name) {
        this(name, null, ActorSystemSetup.empty());
    }

    ActorSystemImpl(String name, Config applicationConfig) {
        this(name, applicationConfig, ActorSystemSetup.empty());
    }

    ActorSystemImpl(String name, Config applicationConfig, ActorSystemSetup setup) {
        this(name, applicationConfig, setup, Optional.empty());
    }

    ActorSystemImpl(String name, Config applicationConfig, ActorSystemSetup setup, Optional<Props> guardianProps) {
        if (name == null || !name.matches(ACTOR_NAME_PATTERN)) {
            throw new IllegalArgumentException(
                    "invalid ActorSystem name [" + name
                            + "], must contain only word characters (i.e. [a-zA-Z0-9] plus non-leading '-' or '_')") ;
        }
        this.name = name;
        this.guardianProps = guardianProps == null ? Optional.empty() : guardianProps;
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        if (classLoader == null) classLoader = ActorSystem.class.getClassLoader();
        Config config = applicationConfig == null ? ConfigFactory.load(classLoader)
                : applicationConfig.withFallback(ConfigFactory.defaultReferenceUnresolved(classLoader)).resolve();
        this.settings = new Settings(classLoader, config, name, setup);
        this.dynamicAccess = createDynamicAccess();
        this.eventStream = new EventStream(this, settings.DebugEventStream);
        eventStream.startStdoutLogger(settings);
        this.logFilter = createLoggingFilter();
        this.log = Logging.getLogger(this, ActorPath.Scheme + "://" + name, getClass());
        this.threadFactory = new MonitorableThreadFactory(name, settings.Daemonicity, classLoader,
                uncaughtExceptionHandler());
        MessageDispatcher startedDispatcher = null;
        Scheduler startedScheduler = null;
        CoordinatedShutdown startedShutdown = null;
        ActorRefProvider startedProvider = null;
        try {
            this.scheduler = startedScheduler = createScheduler();
            this.provider = startedProvider = createProvider();
            this.mailboxes = new Mailboxes(settings, eventStream, provider.deadLetters());
            this.dispatchers = new Dispatchers(settings, this);
            this.dispatcher = startedDispatcher = dispatchers.defaultGlobalDispatcher();
            this.coordinatedShutdown = startedShutdown = new CoordinatedShutdown(this);
            provider.terminationFuture().whenComplete(this::finishTermination);
        } catch (RuntimeException | Error error) {
            abortStartup(error, startedShutdown, startedProvider, startedScheduler, startedDispatcher);
            throw error;
        }
    }

    /**
     * INTERNAL API：启动 provider、默认 logger、死信监听与扩展加载。
     *
     * @return 当前 {@link ActorSystemImpl} 实例
     */
    @io.github.espen7.tapio.annotation.InternalApi
    public ActorSystemImpl start() {
        try {
            registerOnTermination(this::stopScheduler);
            provider.init(this);
            if (settings.LogDeadLetters > 0) {
                this.logDeadLetterListener = systemActorOf(Props.create(DeadLetterListener.class), "deadLetterListener");
            }
            eventStream.startUnsubscriber();
            registerPhaseActorSystemTerminate();
            loadExtensions();
            if (settings.LogConfigOnStart) {
                logConfiguration();
            }
            return this;
        } catch (RuntimeException | Error error) {
            abortStartup(error, coordinatedShutdown, provider, scheduler, dispatcher);
            throw error;
        }
    }

    private void registerPhaseActorSystemTerminate() {
        Config baseConf = settings.config().getConfig(ConfigKeys.COORDINATED_SHUTDOWN);
        coordinatedShutdown.addTask(CoordinatedShutdown.PhaseActorSystemTerminate, "terminate-system", () -> {
            Config confForReason = CoordinatedShutdown.confWithOverrides(baseConf, coordinatedShutdown.shutdownReason());
            boolean terminateSystem = confForReason.getBoolean(ConfigKeys.COORDINATED_SHUTDOWN_TERMINATE_ACTOR_SYSTEM_KEY);
            boolean exitJvm = confForReason.getBoolean(ConfigKeys.COORDINATED_SHUTDOWN_EXIT_JVM_KEY);
            int exitCode = confForReason.getInt(ConfigKeys.COORDINATED_SHUTDOWN_EXIT_CODE_KEY);
            if (exitJvm && terminateSystem) {
                java.time.Duration timeout = coordinatedShutdown.timeout(CoordinatedShutdown.PhaseActorSystemTerminate);
                Thread watchdog = new Thread(() -> {
                    boolean timedOut = false;
                    try {
                        whenTerminated.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
                    } catch (Throwable ignored) {
                        timedOut = true;
                    }
                    if (timedOut && !coordinatedShutdown.isRunningJvmHook()) {
                        System.exit(exitCode);
                    }
                }, "CoordinatedShutdown-exit");
                watchdog.start();
            }
            if (terminateSystem) {
                finalTerminate();
                return whenTerminated.thenApply(ignored -> {
                    if (exitJvm && !coordinatedShutdown.isRunningJvmHook()) {
                        System.exit(exitCode);
                    }
                    return Done.done();
                });
            }
            if (exitJvm && !coordinatedShutdown.isRunningJvmHook()) {
                System.exit(exitCode);
            }
            return CompletableFuture.completedFuture(Done.done());
        });
    }

    private static void abortStartup(Throwable error, CoordinatedShutdown startedShutdown,
                                     ActorRefProvider startedProvider, Scheduler startedScheduler,
                                     MessageDispatcher startedDispatcher) {
        if (error instanceof Error && !NonFatal.apply(error)) return;
        if (startedShutdown != null) startedShutdown.cancelJvmShutdownHook();
        boolean terminationInitiated = false;
        if (startedProvider != null) {
            try {
                InternalActorRef guardian = startedProvider.guardian();
                if (guardian == null) guardian = startedProvider.rootGuardian();
                if (guardian != null) {
                    guardian.stop();
                    terminationInitiated = true;
                }
            } catch (RuntimeException | Error closeError) {
                if (NonFatal.apply(closeError)) error.addSuppressed(closeError);
                else throw closeError;
            }
        }
        if (!terminationInitiated) {
            try {
                if (startedScheduler instanceof java.io.Closeable closeable) closeable.close();
            } catch (java.io.IOException | RuntimeException | Error closeError) {
                if (NonFatal.apply(closeError)) error.addSuppressed(closeError);
                else if (closeError instanceof Error fatalError) throw fatalError;
            }
            try {
                if (startedDispatcher != null) startedDispatcher.shutdown();
            } catch (RuntimeException | Error closeError) {
                if (NonFatal.apply(closeError)) error.addSuppressed(closeError);
                else throw closeError;
            }
        }
    }

    protected Thread.UncaughtExceptionHandler uncaughtExceptionHandler() {
        return (thread, cause) -> {
            if (cause instanceof InterruptedException || NonFatal.apply(cause)) {
                log.error(cause, "Uncaught error from thread [{}]", thread.getName());
            } else if (settings.JvmExitOnFatalError) {
                try {
                    logFatalError("shutting down JVM since 'tapio.jvm-exit-on-fatal-error' is enabled for", cause, thread);
                } finally {
                    System.exit(-1);
                }
            } else {
                try {
                    logFatalError("shutting down", cause, thread);
                } finally {
                    terminate();
                }
            }
        };
    }

    private void logFatalError(String message, Throwable cause, Thread thread) {
        System.err.print("Uncaught error from thread [" + thread.getName() + "]: ");
        System.err.print(cause.getMessage() + ", " + message + " ActorSystem[" + name + "]");
        System.err.println();
        System.err.flush();
        cause.printStackTrace(System.err);
        System.err.flush();
        log.error(cause, "Uncaught error from thread [{}]: " + cause.getMessage() + ", " + message + " ActorSystem[{}]",
                thread.getName(), name);
    }

    protected DynamicAccess createDynamicAccess() {
        return new ReflectiveDynamicAccess(settings.classLoader());
    }

    @Override
    public DynamicAccess dynamicAccess() {
        return dynamicAccess;
    }

    /**
     * 按 {@code tapio.scheduler.implementation} 创建并启动系统调度器。
     *
     * @return 为当前系统创建的调度器
     * @throws IllegalArgumentException 无法加载或构造所配置的调度器
     */
    protected Scheduler createScheduler() {
        String className = settings.SchedulerClass;
        ThreadFactory schedulerThreadFactory = threadFactory.withName(threadFactory.name() + "-scheduler");
        try {
            return dynamicAccess.createInstanceFor(className, Scheduler.class, List.of(
                    Map.entry(Config.class, settings.config()),
                    Map.entry(LoggingAdapter.class, log),
                    Map.entry(ThreadFactory.class, schedulerThreadFactory)));
        } catch (Throwable error) {
            if (error instanceof RuntimeException runtimeError) throw runtimeError;
            if (error instanceof Error fatal) throw fatal;
            throw new IllegalArgumentException("Could not instantiate Scheduler class [" + className + "]", error);
        }
    }

    /**
     * 返回 system name。
     *
     * @return system name
     */
    public String name() {
        return name;
    }

    /**
     * 返回当前系统的 ActorRefProvider。
     *
     * @return 当前系统的 Provider
     */
    @Override
    public ActorRefProvider provider() {
        return provider;
    }

    private ActorRefProvider createProvider() {
        try {
            return dynamicAccess.createInstanceFor(
                    settings.ProviderClass,
                    ActorRefProvider.class,
                    java.util.List.of(java.util.Map.entry(ActorSystemImpl.class, this)));
        } catch (NoSuchMethodException e) {
            try {
                return dynamicAccess.createInstanceFor(
                        settings.ProviderClass,
                        ActorRefProvider.class,
                        java.util.List.of(java.util.Map.entry(ExtendedActorSystem.class, this)));
            } catch (Throwable t) {
                if (t instanceof RuntimeException re) throw re;
                if (t instanceof Error err) throw err;
                throw new ConfigurationException(
                        "Cannot instantiate ActorRefProvider [" + settings.ProviderClass + "]", t);
            }
        } catch (Throwable t) {
            if (t instanceof RuntimeException re) throw re;
            if (t instanceof Error err) throw err;
            throw new ConfigurationException(
                    "Cannot instantiate ActorRefProvider [" + settings.ProviderClass + "]", t);
        }
    }

    /**
     * INTERNAL API：返回本地 ActorSystem 的 UID。
     *
     * @return 系统 UID
     */
    @InternalApi
    public long uid() {
        try {
            return provider.systemUid();
        } catch (RuntimeException | Error error) {
            if (!NonFatal.apply(error)) throw error;
            throw new IllegalStateException(
                    "uid accessed before provider has been initialized. "
                            + "This is a bug, please report at https://github.com/apache/pekko/issues",
                    error);
        }
    }

    Optional<Props> guardianProps() {
        return guardianProps;
    }

    @Override
    public ActorRef actorOf(Props props) {
        if (guardianProps.isEmpty()) return provider.guardian().underlying().attachChild(props, false);
        throw new UnsupportedOperationException(
                "cannot create top-level actor from the outside on ActorSystem with custom user guardian");
    }

    @Override
    public ActorRef actorOf(Props props, String name) {
        if (guardianProps.isEmpty()) return provider.guardian().underlying().attachChild(props, name, false);
        throw new UnsupportedOperationException(
                "cannot create top-level actor [" + name + "] from the outside on ActorSystem with custom user guardian");
    }

    @Override
    public ActorRef systemActorOf(Props props, String name) {
        return provider.systemGuardian().underlying().attachChild(props, name, true);
    }

    @Override
    public ActorSelection actorSelection(String path) {
        return ActorSelection.apply(provider, provider.rootGuardian(), path);
    }

    @Override
    public ActorSelection actorSelection(ActorPath path) {
        return ActorSelection.apply(provider, path);
    }

    @Override
    public void stop(ActorRef actor) {
        ActorPath parent = actor.path().parent();
        LocalActorRef guardian = provider.guardian();
        LocalActorRef systemGuardian = provider.systemGuardian();
        if (guardian.path().equals(parent)) {
            guardian.tell(new StopChild(actor), ActorRef.noSender);
        } else if (systemGuardian.path().equals(parent)) {
            systemGuardian.tell(new StopChild(actor), ActorRef.noSender);
        } else {
            ((InternalActorRef) actor).stop();
        }
    }

    @Override
    public Settings settings() {
        return settings;
    }

    /** 返回此 ActorSystem 的 CoordinatedShutdown。 */
    public CoordinatedShutdown coordinatedShutdown() {
        return coordinatedShutdown;
    }

    @Override
    public ActorRef deadLetters() {
        return provider.deadLetters();
    }

    @Override
    public MessageDispatcher dispatcher() {
        return dispatcher;
    }

    @Override
    public Dispatchers dispatchers() {
        return dispatchers;
    }

    /** 返回此系统的 mailbox 注册表。 */
    public Mailboxes mailboxes() {
        return mailboxes;
    }

    @Override
    public Scheduler scheduler() {
        return scheduler;
    }

    @Override
    public ThreadFactory threadFactory() {
        return threadFactory;
    }

    @Override
    public EventStream eventStream() {
        return eventStream;
    }

    @Override
    public LoggingAdapter log() {
        return log;
    }

    @Override
    public LoggingFilter logFilter() {
        return logFilter;
    }

    @Override
    public void logConfiguration() {
        log.info(settings.config().root().render());
    }

    private LoggingFilter createLoggingFilter() {
        try {
            return dynamicAccess.createInstanceFor(settings.LoggingFilter, LoggingFilter.class, List.of(
                    Map.entry(Settings.class, settings),
                    Map.entry(EventStream.class, eventStream)));
        } catch (Throwable error) {
            if (error instanceof RuntimeException runtimeError) throw runtimeError;
            if (error instanceof Error fatal) throw fatal;
            throw new IllegalArgumentException("Could not instantiate LoggingFilter [" + settings.LoggingFilter + "]", error);
        }
    }

    boolean debugLifecycle() {
        return settings.DebugLifecycle;
    }

    boolean debugAutoReceive() {
        return settings.DebugAutoReceive;
    }

    boolean debugUnhandled() {
        return settings.DebugUnhandledMessage;
    }

    /**
     * 发起系统关闭。
     *
     * <p>Terminate 是幂等的。Actor tree 先结束，Scheduler 和 Dispatcher 随后
     * 释放，最后完成 whenTerminated。</p>
     */
    @Override
    public CompletionStage<Terminated> terminate() {
        if (settings.CoordinatedShutdownRunByActorSystemTerminate) {
            coordinatedShutdown.runAll(CoordinatedShutdown.actorSystemTerminateReason());
        } else {
            finalTerminate();
        }
        return whenTerminated;
    }

    @SuppressWarnings("unchecked")
    private <T extends Extension> T findExtension(ExtensionId<T> ext) {
        Object value = extensions.get(ext);
        if (value instanceof CountDownLatch latch) {
            boolean interrupted = false;
            try {
                long timeout = settings.config().getDuration(ConfigKeys.ACTOR_CREATION_TIMEOUT).toNanos();
                while (true) {
                    try {
                        if (!latch.await(timeout, TimeUnit.NANOSECONDS)) {
                            throw new IllegalStateException(
                                    "Extension [" + ext + "] is still being created after the creation-timeout");
                        }
                        break;
                    } catch (InterruptedException ignored) {
                        interrupted = true;
                    }
                }
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
            return findExtension(ext);
        }
        if (value instanceof Throwable error) {
            ActorCell.<RuntimeException>throwUnchecked(error);
            return null;
        }
        return (T) value;
    }

    @Override
    public final <T extends Extension> T registerExtension(ExtensionId<T> ext) {
        while (true) {
            T existing = findExtension(ext);
            if (existing != null) {
                return existing;
            }
            CountDownLatch inProcessOfRegistration = new CountDownLatch(1);
            if (extensions.putIfAbsent(ext, inProcessOfRegistration) == null) {
                try {
                    T instance = ext.createExtension(this);
                    if (instance == null) {
                        throw new IllegalStateException("Extension instance created as 'null' for extension [" + ext + "]");
                    }
                    extensions.replace(ext, inProcessOfRegistration, instance);
                    return instance;
                } catch (Throwable error) {
                    extensions.replace(ext, inProcessOfRegistration, error);
                    ActorCell.<RuntimeException>throwUnchecked(error);
                    return null;
                } finally {
                    inProcessOfRegistration.countDown();
                }
            }
        }
    }

    @Override
    public <T extends Extension> T extension(ExtensionId<T> ext) {
        T found = findExtension(ext);
        if (found == null) {
            throw new IllegalArgumentException("Trying to get non-registered extension [" + ext + "]");
        }
        return found;
    }

    @Override
    public boolean hasExtension(ExtensionId<? extends Extension> ext) {
        return findExtension(ext) != null;
    }

    private void loadExtensions() {
        loadExtensions(ConfigKeys.LIBRARY_EXTENSIONS, true);
        loadExtensions(ConfigKeys.EXTENSIONS, false);
    }

    private void loadExtensions(String key, boolean throwOnLoadFail) {
        for (String fqcn : settings.config().getStringList(key)) {
            Object loaded;
            try {
                try {
                    loaded = dynamicAccess.getObjectFor(fqcn, Object.class);
                } catch (Throwable firstProblem) {
                    try {
                        loaded = dynamicAccess.createInstanceFor(fqcn, Object.class, List.of());
                    } catch (Throwable ignored) {
                        throw firstProblem;
                    }
                }
            } catch (Throwable problem) {
                if (!throwOnLoadFail) {
                    log.error(problem, "While trying to load extension [{}], skipping...", fqcn);
                    continue;
                }
                throw new RuntimeException("While trying to load extension [" + fqcn + "]", problem);
            }
            if (loaded instanceof ExtensionIdProvider providerExt) {
                registerExtension(providerExt.lookup());
            } else if (loaded instanceof ExtensionId<?> id) {
                registerExtension(id);
            } else {
                if (!throwOnLoadFail) {
                    log.error("[{}] is not an 'ExtensionIdProvider' or 'ExtensionId', skipping...", fqcn);
                } else {
                    throw new RuntimeException("[" + fqcn + "] is not an 'ExtensionIdProvider' or 'ExtensionId'");
                }
            }
        }
    }

    @Override
    public CompletionStage<Terminated> getWhenTerminated() {
        return whenTerminated;
    }

    @Override
    public void registerOnTermination(Runnable code) {
        java.util.Objects.requireNonNull(code, "code must not be null");
        for (; ; ) {
            CompletableFuture<Terminated> current = terminationCallbacksRef.get();
            if (current == null) {
                throw new java.util.concurrent.RejectedExecutionException("ActorSystem already terminated.");
            }
            CompletableFuture<Terminated> next = new CompletableFuture<>();
            if (terminationCallbacksRef.compareAndSet(current, next)) {
                next.whenCompleteAsync((terminated, error) -> {
                    try {
                        code.run();
                    } catch (Throwable t) {
                        if (!NonFatal.apply(t)) {
                            throw t;
                        }
                        dispatcher.reportFailure(t);
                    } finally {
                        if (error != null) current.completeExceptionally(error);
                        else current.complete(terminated);
                    }
                }, dispatcher);
                return;
            }
        }
    }

    private void stopScheduler() {
        if (scheduler instanceof java.io.Closeable closeable) {
            try {
                closeable.close();
            } catch (java.io.IOException | RuntimeException error) {
                log.error(error, "Error during actor system termination");
            }
        }
    }

    private void finishTermination(Terminated terminated, Throwable failure) {
        CompletableFuture<Terminated> head = terminationCallbacksRef.getAndSet(null);
        if (head != null) {
            if (failure == null) head.complete(terminated);
            else head.completeExceptionally(failure);
        }
    }

    void finalTerminate() {
        if (!settings.LogDeadLettersDuringShutdown && logDeadLetterListener != null) {
            stop(logDeadLetterListener);
        }
        provider.guardian().stop();
        coordinatedShutdown.cancelJvmShutdownHook();
    }

    /** 按 Pekko close 超时等待 ActorSystem 完成终止。 */
    @Override
    public void close() throws TimeoutException {
        terminate();
        try {
            whenTerminated.get(settings.config().getDuration(ConfigKeys.COORDINATED_SHUTDOWN_CLOSE_ACTOR_SYSTEM_TIMEOUT)
                    .toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while closing ActorSystem", error);
        } catch (ExecutionException error) {
            throw new IllegalStateException("ActorSystem did not terminate", error);
        }
    }
}
