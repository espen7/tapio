[返回总目录](README.md) | [上一篇：05 · 时间轮、模式与工具箱](05-scheduler-patterns-and-actor-utilities.md) | [下一篇：07 · 走向分布式的三块基石](07-serialization-coordination-and-discovery.md)

# 06 · 可观测与优雅退场：EventStream、日志管道、死信与 CoordinatedShutdown

一个 Actor 运行时不仅要跑得快，还要在出问题时"看得见"、在发版退出时"收得干净"。在 Tapio（以及 Apache Pekko）里，可观测与生命周期收尾并不是外挂的零散工具，而是深深嵌入 `ActorSystem` 启动与终止主干的两条神经系统：一条是承载日志、死信和领域事件的 `EventStream`，另一条是统筹所有组件退场顺序的 `CoordinatedShutdown`。

## 带着问题读源码

1. **`EventStream` 按 Java 类型继承关系订阅事件（订了 `LogEvent` 就能收到 `Debug`/`Info`/`Warning`/`Error`），那每次 `publish` 都得现场扫描继承树吗？** 在高并发打日志时，它怎么做到读路径几乎无锁？
2. **`ActorSystem` 刚启动时连默认 Logger Actor 都还没创建，快关闭时 Logger Actor 又要先停——这两个"空窗期"里的日志去哪了？** 如果关闭瞬间 Logger 邮箱里还积压着没来得及打印的 ERROR 日志呢？
3. **调用 `ActorSystem.terminate()` 之后，用户 Actor、系统守护者、关闭钩子、默认 Logger 和 Scheduler 到底是按什么严格顺序一一退场的？**

---

## 一、`EventStream` 与 `SubclassifiedIndex`：写时建树、读时快照

`EventStream`（[EventStream.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/EventStream.java)）继承 `SubchannelClassification`（[SubchannelClassification.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/SubchannelClassification.java)），后者又继承 `LoggingBus`。整个事件总线最核心的秘密在于"双层结构"：

- **写路径（订阅/退订）**：在 `synchronized (subscriptions)` 锁内修改 [SubclassifiedIndex.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/util/SubclassifiedIndex.java) 维护的继承分类树。`EventStream` 提供的 `Subclassification<Class<?>>` 规则极其直白：`isEqual` 用 `left == right`，`isSubclass` 用 `right.isAssignableFrom(left)`。每当新增或移除订阅，索引返回受影响的 `Map<Class<?>, Set<ActorRef>> diff`，`SubchannelClassification` 复制出一份全新的不可变 `Map.copyOf(updated)`，一次性替换掉 `private volatile Map<Class<?>, Set<ActorRef>> cache`。
- **读路径（`publish`）**：直接读取 `volatile cache.get(event.getClass())`！**只要这个事件类曾经被发布过一次，热路径就是一次无锁的 `HashMap` 查找 + 循环 `tell`**。只有遇到首次出现的事件类（`recipients == null`）时，才走双重检查锁调用 `subscriptions.addKey(classifier)`，让它自动继承所有父类型的订阅者集合并写回 `cache`。

看一眼 [SubchannelClassification.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/SubchannelClassification.java#L63-L79) 的 `publish` 实现，就能直观感受到这种"写慢读快"的设计哲学：

```java
@Override
public void publish(Object event) {
    Class<?> classifier = classify(event);
    Set<ActorRef> recipients = cache.get(classifier);
    if (recipients == null) {
        synchronized (subscriptions) {
            recipients = cache.get(classifier);
            if (recipients == null) {
                addToCache(subscriptions.addKey(classifier));
                recipients = cache.get(classifier);
            }
        }
    }
    for (ActorRef recipient : recipients) publish(event, recipient);
}
```

而在写路径上，[SubclassifiedIndex.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/util/SubclassifiedIndex.java) 会按继承关系把新节点插入树中（`integrate` 方法会把已存在的子类节点挂到新父类节点之下，并把父类的订阅集合向下继承给子节点）。因为每次修改返回的 `diff` 最终都用 `Set.copyOf` 和 `Map.copyOf` 生成新的不可变快照，所以正在遍历 `recipients` 的其他发布线程**永远不会抛出 `ConcurrentModificationException`**。

### 别忘了退订泄漏：`EventStreamUnsubscriber`

如果一个临时 Actor 订阅了 `EventStream`，后来它死掉了却没调用 `unsubscribe`，`cache` 就会永久持有它的 `ActorRef` 引用。为此，系统在 `ActorSystemImpl.start()` 时调用 `eventStream.startUnsubscriber()`，在 `internalDispatcher` 上启动内部系统 Actor [EventStreamUnsubscriber.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/EventStreamUnsubscriber.java)。

但这里有个鸡生蛋的问题：**在 `EventStreamUnsubscriber` 启动之前，`StandardOutLogger` 等早期订阅者就已经调用 `subscribe` 了！** `EventStream` 用一个单字段 `AtomicReference<UnsubscriberState>` 状态机优雅解决了这个时序交接（摘录自 [EventStream.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/EventStream.java#L129-L153)）：

```java
boolean initUnsubscriber(ActorRef unsubscriber) {
    if (system == null) return false;
    for (; ; ) {
        UnsubscriberState current = initiallySubscribedOrUnsubscriber.get();
        if (current instanceof ActiveUnsubscriber present) {
            if (debug) {
                publish(new Debug(Logging.simpleName(this), getClass(),
                        "not using unsubscriber " + unsubscriber + ", because already initialized with "
                                + present.unsubscriber()));
            }
            return false;
        }
        InitialSubscriptions initial = (InitialSubscriptions) current;
        if (initiallySubscribedOrUnsubscriber.compareAndSet(current, new ActiveUnsubscriber(unsubscriber))) {
            if (debug) {
                publish(new Debug(Logging.simpleName(this), getClass(),
                        "initialized unsubscriber to: " + unsubscriber + ", registering "
                                + initial.subscribers().size() + " initial subscribers with it"));
            }
            initial.subscribers().forEach(this::registerWithUnsubscriber);
            return true;
        }
    }
}
```

- 初始态是 `InitialSubscriptions(Set<ActorRef> subscribers)`，期间的 `subscribe`/`unsubscribe` 都通过 CAS 增删这个不可变集合。
- `EventStreamUnsubscriber` 启动后调用 `initUnsubscriber(unsubscriber)`，用 CAS 原子切换到 `ActiveUnsubscriber(ActorRef unsubscriber)`，并把刚才攒下的所有早期订阅者逐一发 `Register(subscriber)` 补做 `context.watch(...)`。
- 此后，每次 `subscribe` 都会异步发 `Register`，每次 `unsubscribe` 会发 `UnregisterIfNoMoreSubscribedChannels`（内部用 `eventStream.hasSubscriptions` 确认没有任何残留订阅后再 `unwatch`），而一旦被观察者终止，收到 `Terminated` 就自动执行 `eventStream.unsubscribe(message.actor())`。
- 另外注意构造 `EventStream(null)`（无 `ActorSystem` 的独立总线模式）时，不启动 unsubscriber，而是在 `publish(event, subscriber)` 里直接检查 `internal.isTerminated()` 并懒退订。

---

## 二、日志管道的双保险：从启动兜底到终止刷盘

Tapio 的日志核心与业务完全异步解耦：业务调用 `log.info(...)` 只是往 `EventStream` 里 publish 一条 `LogEvent`，由配置在 `tapio.loggers` 里的 Logger Actor 在自己的线程里真正输出。这就引出了启动和关闭时的"接力棒"设计，全部收口在 [LoggingBus.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/LoggingBus.java) 中：

```mermaid
sequenceDiagram
    participant Sys as ActorSystemImpl
    participant Bus as LoggingBus / EventStream
    participant Out as StandardOutLogger
    participant LogA as DefaultLogger / Slf4jLogger
    participant MB as LoggerMailbox

    Note over Sys,Out: 启动阶段：同步兜底 → 握手切换
    Sys->>Bus: startStdoutLogger(settings)
    Bus->>Out: 订阅 tapio.stdout-loglevel 及以上通道
    Sys->>Bus: startDefaultLoggers(system)
    Bus->>LogA: systemActorOf("logN-Slf4jLogger")
    Bus->>LogA: Patterns.ask(InitializeLogger(bus), loggerStartTimeout)
    LogA-->>Bus: LoggerInitialized.getInstance()
    Bus->>LogA: 按 tapio.loglevel 订阅通道
    Bus->>Out: unsubscribe(StandardOutLogger)（若配置未显式保留）

    Note over Sys,MB: 运行阶段：异步解耦
    Sys->>Bus: publish(Info / Warning / Error)
    Bus->>LogA: tell(event, noSender) → 进入 LoggerMailbox

    Note over Sys,MB: 关闭阶段：恢复兜底 → 刷盘保命
    Sys->>Bus: stopDefaultLoggers(system)
    Bus->>Out: 重新订阅 StandardOutLogger
    Bus->>LogA: unsubscribe(logger) + stop()
    LogA->>MB: cleanUp(owner, deadLetters)
    MB->>Out: 将剩余满足当前 logLevel 的 LogEvent 同步刷到 stdout
```

这里有四处值得反复品味的源码细节：

1. **同步兜底单例 [StandardOutLogger.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/StandardOutLogger.java)**：它继承 `MinimalActorRef`、不依赖任何 `ActorSystem` 和线程池，`tell` 里直接调用 `print(message)` 同步输出到标准输出。只要配置没有显式把 `StandardOutLogger` 留在 `tapio.loggers` 里，默认 Logger 握手成功后就会把它退订。
2. **启动握手与超时保护**：`LoggingBus.addLogger` 通过 `Patterns.ask(actor, new InitializeLogger(this), system.settings().LoggerStartTimeout)` 等待 Logger 回复 `LoggerInitialized.getInstance()`。如果配置了多个 Logger，它们全部初始化完毕后才会在 `guard` 锁内原子替换 `loggers` 与 `_logLevel`；一旦中途失败且已发布，还会触发 `restorePreviousLoggers` 回滚并安全停止已启动的 Logger。
3. **[DefaultLogger.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/DefaultLogger.java) 与 [LoggerMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/LoggerMailbox.java)**：无论是 `DefaultLogger` 还是 `Slf4jLogger`，都实现了 `RequiresMessageQueue<LoggerMessageQueueSemantics>`，因此强制分配到 `LoggerMailbox`。当 Actor 停止触发 `cleanUp` 时，`LoggerMailbox` 会排空队列中尚未消费的消息——**只要符合当前 `eventStream().logLevel()`，全部交给 `StandardOutLogger.INSTANCE` 同步刷出**，保证临终遗言不进黑洞。
4. **`Slf4jLogger` 的包路径与 MDC 写入顺序**：实际实现在 [Slf4jLogger.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/slf4j/Slf4jLogger.java)（包名是 `io.github.espen7.tapio.event.slf4j`，注意不是 `event` 直属包！）。核心方法 `withMdc` 清晰定义了写入顺序与清理保证（摘录自 [Slf4jLogger.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/slf4j/Slf4jLogger.java#L74-L92)）：

```java
protected final void withMdc(LogEvent event, String logSource, String systemName, String address, String uid,
                             BiConsumer<String, String> put, Runnable clear, Runnable statement) {
    if (event.marker() != null) {
        event.marker().properties().forEach((key, value) -> put.accept(key, String.valueOf(value)));
    }
    put.accept(mdcTapioSourceAttributeName, logSource);
    put.accept(mdcThreadAttributeName, event.threadName());
    put.accept(mdcTapioTimestamp, formatTimestamp(event.timestamp()));
    put.accept(mdcActorSystemAttributeName, systemName);
    put.accept(mdcTapioAddressAttributeName, address);
    if (!uid.isEmpty()) put.accept(mdcTapioUidAttributeName, uid);
    event.mdc().forEach((key, value) -> put.accept(key, String.valueOf(value)));
    try {
        statement.run();
    } finally {
        clear.run();
    }
}
```

顺序非常有讲究：先写 marker 属性，再写 6 个标准键（`tapioSource`、`sourceThread`、`tapioTimestamp`、`sourceActorSystem`、`tapioAddress` 与非空时的 `tapioUid`），最后才写 `event.mdc()`（因此业务自定义 MDC 可以覆盖同名标准键）；执行完打印后在 `finally` 里调用 `MDC.clear()`，防止线程复用把上一条日志的 traceId 串到下一条。

再补充两个常被问到的小细节：

- **`tapio.loggers` 为空时的兜底**：`LoggingBus.startDefaultLoggers` 会自动补上 `DefaultLogger.class.getName()`，同时过滤掉 `StandardOutLogger.class.getName()`（避免把单例伪 Actor 当普通 Actor 去 `systemActorOf` 创建）。如果启用了 `DebugUnhandledMessage`，还会顺手启动 `UnhandledMessageForwarder` 并订阅 `UnhandledMessage.class`。
- **关闭时的顺序**：`stopDefaultLoggers` 先在 `guard` 锁内置 `defaultLoggersStopped = true`（防止启动阶段并发发布覆盖），再恢复 `StandardOutLogger.INSTANCE` 订阅，最后逐个执行 `unsubscribe(logger)` → `ref.stop()`，触发 `LoggerMailbox.cleanUp`。

> [!NOTE]
> 在日志输出前还有两道轻量守卫：[DefaultLoggingFilter.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/DefaultLoggingFilter.java) 绑定 `eventStream::logLevel` 动态判断级别（避免每条 `debug` 都拼字符串）；[LoggingReceive.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/LoggingReceive.java) 在 `tapio.actor.debug.receive = on` 时装饰 `Receive`，在 `isDefinedAt` 里顺手发一条 `"received handled/unhandled message ... from ..."` 的 `Debug` 事件。

---

## 三、`DeadLetterListener`：计数、限流窗口与关闭期静默

消息投递给已终止 Actor、被路由器丢弃（`Dropped`），或未被 `receive` 处理（`UnhandledMessage`），都会汇聚到 [DeadLetterListener.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/DeadLetterListener.java)（仅在 `tapio.log-dead-letters > 0` 时由 `ActorSystemImpl.start()` 创建）。它的默认配置是：`log-dead-letters = 10`、`log-dead-letters-during-shutdown = off`、`log-dead-letters-suspend-duration = 5 minutes`。

源码里最干净的设计是它用 `context.become` 做了一个两态限流机：

- **正常态 `receive()`**：每次收到非抑制死信就递增 `count`（到达 `Integer.MAX_VALUE` 会重置为 `1` 并打 INFO 提示）；当 `count == maxCount` 且 `suspendDuration != null` 时，记录 `suspendDeadline = System.nanoTime() + suspendDuration.toNanos()`，并 `context.become(receiveWhenSuspended())`。如果 `suspendDuration == null`（无限挂起），则直接 `context.stop(self)` 彻底静默。
- **挂起态 `receiveWhenSuspended()`**：静默累计 `count`，不打印日志；直到 `System.nanoTime() - suspendDeadline > 0` 后才打印恢复日志，明确告诉你期间吞掉了多少条（`count - maxCount - 1`），把 `count` 清零并切回 `receive()`。
- **两层抑制规则（`isSuppressed`）**：如果外层是 `WrappedMessage` 且解包后实现 `DeadLetterSuppression`，直接跳过；如果 `log-dead-letters-during-shutdown = off`，且 `CoordinatedShutdown.shutdownReason()` 已非空并按 `reason-overrides` 合并后的 `terminate-actor-system` 为 `true`，也直接静默——防止系统正常关闭时刷屏上万条无意义的死信日志。

下面是 `DeadLetterListener` 的状态流转（与 `tapio.log-dead-letters`、`tapio.log-dead-letters-suspend-duration` 一一对应）：

```mermaid
stateDiagram-v2
    [*] --> Active : "LogDeadLetters > 0 启动并订阅 DeadLetter / Dropped / UnhandledMessage"
    Active --> Active : "count < maxCount 或 Integer.MAX_VALUE 常开"
    Active --> Suspended : "count == maxCount 且 suspendDuration != null"
    Active --> Stopped : "count == maxCount 且 suspendDuration == null"
    Suspended --> Suspended : "未过 suspendDeadline，仅递增 count"
    Suspended --> Active : "已过 suspendDeadline，打印漏记数量并归零"
    Stopped --> [*]
```

另外留意一个小细节：在 `DeadLetterListener.logDeadLetter` 中，消息会带上 `ActorLogMarker.deadLetter(messageClass)`，并以 `Info` 级别（而非 `Warning`/`Error`）发布回 `EventStream`；`preRestart` 和 `postRestart` 都被覆写为空，避免计数状态因重启被意外清零。

---

## 四、`CoordinatedShutdown` 与 `ActorSystem.terminate()` 全链路

在分布式系统里，停机不能直接粗暴地 `provider.guardian().stop()`。你必须先摘掉对外流量、等在途请求处理完、让 Cluster Sharding 优雅迁移分片、发出 `Cluster.leave()`、最后才销毁 `ActorSystem`。这就是 [CoordinatedShutdown.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/CoordinatedShutdown.java) 的职责。

### 1. 配置驱动的阶段 DAG

`phasesFromConfig` 从 `tapio.coordinated-shutdown.phases` 读取每个阶段的 `timeout`（默认 `5s`）、`depends-on`、`recover`（默认 `true`，单任务失败或超时只记 warning 不阻断后续阶段）和 `enabled`（默认 `true`），然后通过 DFS 后序遍历 `computeOrderedPhases` 执行拓扑排序并检测环路：

```mermaid
flowchart LR
    P1["before-service-unbind"] --> P2["service-unbind"]
    P2 --> P3["service-requests-done"]
    P3 --> P4["service-stop"]
    P4 --> P5["before-cluster-shutdown"]
    P5 --> P6["cluster-sharding-shutdown-region (10s)"]
    P6 --> P7["cluster-leave"]
    P7 --> P8["cluster-exiting (10s)"]
    P8 --> P9["cluster-exiting-done"]
    P9 --> P10["cluster-shutdown"]
    P10 --> P11["before-actor-system-terminate"]
    P11 --> P12["actor-system-terminate (10s)"]
```

几个关键实现机制：

- **幂等触发与原因覆盖**：`run(reason, fromPhase)` 用 `runStarted.compareAndSet(null, reason)` 确保关闭流程只启动一次，后续调用者共享同一个 `runPromise`。不同 `Reason`（如 `ClusterDowningReason`、`ClusterJoinUnsuccessfulReason`）会通过 `confWithOverrides` 读取 `reason-overrides` 合并配置（例如将 `exit-code` 覆盖为 `-1`）。
- **不可变任务集**：任务登记在 `ConcurrentHashMap<String, StrictPhaseDefinition>` 中，每个 `TaskDefinition` 维护 `TaskPending` / `TaskCancelled` / `TaskRunning` 三态原子引用；同阶段内全部任务并行执行（`CompletableFuture.allOf`），外层再包一层 `withTimeout` 防止挂死。
- **统一终止监视器**：`addActorTerminationTask` 不再为每个任务临时建 Actor，而是惰性创建单例系统 Actor [CoordinatedShutdownTerminationWatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/CoordinatedShutdownTerminationWatcher.java)（继承 `AbstractActorWithTimers`），统一 `watch` 目标并挂单次超时定时器。

### 2. 从 `terminate()` 到 `whenTerminated` 的最后十米

把 [ActorSystemImpl.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSystemImpl.java) 与 [LocalActorRefProvider.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LocalActorRefProvider.java) 串起来，完整终止链如下（其中 [SystemGuardian.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/SystemGuardian.java) 只定义协调消息枚举 `RegisterTerminationHook` / `TerminationHook` / `TerminationHookDone`，Actor 实现类则是 `LocalActorRefProvider` 里的静态内部类 `SystemGuardian`）：

```java
// ActorSystemImpl.java
void finalTerminate() {
    if (!settings.LogDeadLettersDuringShutdown && logDeadLetterListener != null) {
        stop(logDeadLetterListener);
    }
    provider.guardian().stop();
    coordinatedShutdown.cancelJvmShutdownHook();
}
```

1. 调用 `system.terminate()`：若开启 `tapio.coordinated-shutdown.run-by-actor-system-terminate`（默认 `on`），则启动 `coordinatedShutdown.runAll(actorSystemTerminateReason())`；否则直调 `finalTerminate()`。
2. 走到最后一个阶段 `actor-system-terminate`：执行 `ActorSystemImpl.registerPhaseActorSystemTerminate()` 预先注册的 `"terminate-system"` 任务（若同时配置 `exit-jvm = on`，还会先拉起 `"CoordinatedShutdown-exit"` 看门狗线程兜底 `System.exit`），最终调用 `finalTerminate()`。
3. `finalTerminate()` 停止 `deadLetterListener`（关闭期不记录死信时）、停止 `/user` guardian，并注销 JVM shutdown hook（避免退出时重复跑）。
4. `/user` guardian 及其全部业务子 Actor 停止完毕 → 监视它的 `SystemGuardian` 收到 `Terminated`，切换为 `terminating()`，向所有通过 `RegisterTerminationHook` 注册的系统钩子发送 `TerminationHook.INSTANCE`。
5. 所有钩子回复 `TerminationHookDone.INSTANCE` 或终止 → `SystemGuardian` 调用 `eventStream().stopDefaultLoggers(system)`（恢复 stdout 兜底 + 退订停止默认 logger + 触发 `LoggerMailbox` 刷盘），然后 `context.stop(self)`。
6. 监视 `SystemGuardian` 的 `rootGuardian` 随后停止 → 根守护者的父级 `theOneWhoWalksTheBubblesOfSpaceTime` 收到 `DeathWatchNotification` 并完成 `terminationPromise`。
7. `ActorSystemImpl.finishTermination` 触发 `registerOnTermination` 回调链（注意 `start()` 首位注册了 `this::stopScheduler`，由于回调按 **LIFO** 在 `dispatcher` 上执行，用户回调会先跑完，最后才关闭 `Scheduler` 并完成 `whenTerminated`）。

把 `SystemGuardian` 在收到 `/user` 终止信号后的核心代码摘出来看一眼，就能彻底理解它为什么能兜住系统日志的最后一口气（摘录自 [LocalActorRefProvider.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LocalActorRefProvider.java#L514-L556)）：

```java
@Override
public PartialFunction<Object, Void> receive() {
    return ReceiveBuilder.create()
            .match(Terminated.class, terminated -> terminated.actor().equals(guardian), terminated -> {
                context.become(terminating());
                for (ActorRef hook : terminationHooks) hook.tell(TerminationHook.INSTANCE, self);
                stopWhenAllTerminationHooksDone();
            })
            .match(RegisterTerminationHook.class, register -> !sender().equals(context.system().deadLetters()),
                    register -> {
                        Set<ActorRef> updated = new HashSet<>(terminationHooks);
                        updated.add(sender());
                        terminationHooks = Set.copyOf(updated);
                        context.watch(sender());
                    })
            .build().onMessage();
}

private void stopWhenAllTerminationHooksDone() {
    if (terminationHooks.isEmpty()) {
        context.system().eventStream().stopDefaultLoggers(context.system());
        context.stop(self);
    }
}
```

只要还有一个系统钩子（比如 Remoting endpoint、Cluster 组件）没回复 `TerminationHookDone` 也没有退出，`stopDefaultLoggers` 就不会提前执行——整个关闭期间的所有诊断日志都有保障。

> [!WARNING]
> 如果你开启了 `tapio.coordinated-shutdown.run-by-jvm-shutdown-hook = on`（默认开启），`CoordinatedShutdown` 构造时会注册 JVM shutdown hook，并在 `terminate()` 走到 `finalTerminate()` 时注销它。在 JVM 退出钩子里等待的总时长至少为 `Math.max(totalTimeout(), 3s)`，且若在钩子线程内执行，`ActorSystemImpl` 的 `"CoordinatedShutdown-exit"` 看门狗会跳过 `System.exit` 以避免死锁。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [EventStream.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/EventStream.java) | `actor/src/main/scala/org/apache/pekko/event/EventStream.scala` | 使用 `sealed interface UnsubscriberState` 与 `record` 表达未启动/已启动交接状态 |
| [SubchannelClassification.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/SubchannelClassification.java) | `actor/src/main/scala/org/apache/pekko/event/EventBus.scala` | 写时锁 `subscriptions`，读时 `volatile Map.copyOf` 不可变快照 |
| [SubclassifiedIndex.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/util/SubclassifiedIndex.java) | `actor/src/main/scala/org/apache/pekko/util/SubclassifiedIndex.scala` | 纯 Java 泛型实现，保持与上游一致的子类型节点整合与变更合并语义 |
| [EventStreamUnsubscriber.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/EventStreamUnsubscriber.java) | `actor/src/main/scala/org/apache/pekko/event/EventStreamUnsubscriber.scala` | 固定挂载于 `Dispatchers.InternalDispatcherId`，保持全系统唯一递增命名 |
| [LoggingBus.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/LoggingBus.java) | `actor/src/main/scala/org/apache/pekko/event/Logging.scala` | 用 `ReentrantLock` 保护 `loggers` 与 `_logLevel` 切换；支持启动失败回滚 |
| [DefaultLogger.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/DefaultLogger.java) | `actor/src/main/scala/org/apache/pekko/event/Logging.scala` | 声明 `RequiresMessageQueue<LoggerMessageQueueSemantics>` |
| [StandardOutLogger.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/StandardOutLogger.java) | `actor/src/main/scala/org/apache/pekko/event/Logging.scala` | 继承 `MinimalActorRef`，全局单例 `INSTANCE` |
| [LoggerMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/LoggerMailbox.java) | `actor/src/main/scala/org/apache/pekko/event/Logging.scala` | `cleanUp` 阶段同步把达标剩余日志刷给 `StandardOutLogger.INSTANCE` |
| [Slf4jLogger.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/slf4j/Slf4jLogger.java) | `slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala` | 保持 `event.slf4j` 包路径与标准 MDC 键（前缀改为 `tapio*`），仅依赖 `slf4j-api` |
| [LoggingReceive.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/LoggingReceive.java) | `actor/src/main/scala/org/apache/pekko/event/LoggingReceive.scala` | 实现 `PartialFunction<Object, Void>`，`isDefinedAt` 触发 DEBUG 事件 |
| [DefaultLoggingFilter.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/DefaultLoggingFilter.java) | `actor/src/main/scala/org/apache/pekko/event/Logging.scala` | 支持构造器反射契约 `(Settings, EventStream)` 与 `Supplier<Level>` |
| [DeadLetterListener.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/event/DeadLetterListener.java) | `actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala` | 保留计数、挂起窗口限流与 `CoordinatedShutdown` 原因覆盖判断 |
| [CoordinatedShutdown.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/CoordinatedShutdown.java) | `actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala` | 改用 `StrictPhaseDefinition` 不可变任务集合与单例 `CoordinatedShutdownTerminationWatcher` |
| [SystemGuardian.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/SystemGuardian.java) | `actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala` | 协调消息独立为 `SystemGuardian` 枚举容器，Actor 本体在 `LocalActorRefProvider` 内 |

---

## 读完源码的实战直觉与避坑指南

1. **生产环境切换 SLF4J 时别写错包名**：Tapio 中 `Slf4jLogger` 位于 `io.github.espen7.tapio.event.slf4j.Slf4jLogger`，且库本身不带日志后端实现；配置 `tapio.loggers` 时务必核对完整类名，并确保应用 classpath 引入了真实的 SLF4J provider（如 Logback）。
2. **业务退出逻辑挂进 `CoordinatedShutdown`，不要写裸 JVM shutdown hook**：裸 hook 之间完全无序，很可能在你正在刷盘或提交偏移量时 `ActorSystem` 已经被拆了。按语义挂进 `service-unbind` / `service-requests-done` / `before-cluster-shutdown` / `before-actor-system-terminate`，框架才会为你保证 DAG 拓扑顺序和阶段超时。
3. **死信日志不是"越多越全"，合理利用 `DeadLetterSuppression`**：对于心跳探测超时、预期内的旧请求回包等无害消息，让其实现 `DeadLetterSuppression`（或开启挂起窗口 `log-dead-letters-suspend-duration`），避免死信刷屏淹没真正需要关注的异常终止信号。
4. **不要在 `EventStream` 订阅里做阻塞操作**：`EventStream` 虽然是异步 `tell`，但同一事件类的 `publish` 靠不可变快照高并发广播；若订阅者处理过慢且无界堆积，依然会拖垮订阅者自己的邮箱乃至内存。

---

至此，单机 `tapio-actor` 核心能力已经全部拆解完毕。下一篇我们正式迈向分布式——跨出单个 JVM 之前，先看清楚三块决定成败的基石：如何安全、可演进地把消息变成字节（`Serialization`）、如何在网络分区里守住互斥权（`Lease SPI`），以及节点如何在未知环境中找到彼此（`Service Discovery`）。

[返回总目录](README.md) | [上一篇：05 · 时间轮、模式与工具箱](05-scheduler-patterns-and-actor-utilities.md) | [下一篇：07 · 走向分布式的三块基石](07-serialization-coordination-and-discovery.md)
