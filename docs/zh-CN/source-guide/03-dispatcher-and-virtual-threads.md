[返回总目录](README.md) | [上一篇：02 · 一条消息的奇幻漂流](02-mailbox-and-message-dispatch.md) | [下一篇：04 · Let It Crash 的真相](04-supervision-fault-handling-and-deathwatch.md)

# 03 · Dispatcher 调度引擎：生命周期、延迟关闭与 Java 25 虚拟线程

如果说 `Mailbox` 是 Actor 的心脏瓣膜，那 `Dispatcher` 就是给整座城市供电的调度电网。但一个容易被忽略的事实是：**Dispatcher 并不是“一旦启动就永久占着线程池不放”的静态单例**——它要精确统计里面还住着多少“居民”（Actor 和在途任务），没人住了就按倒计时自我关闭，有人搬进来或新消息抵达时又能原地起死回生。

这一篇我们把 `Dispatcher` 的继承链、三态延迟关闭状态机、`ForkJoinPool` / `ThreadPoolExecutor` / `PinnedDispatcher` 装配细节，以及 Java 25 虚拟线程的两条接入路线一次拆透。

## 带着问题读源码

1. **为什么 `Dispatchers` 注册表在 `ActorSystem` 终止时并不批量 `shutdown` 所有 Dispatcher？** 那空闲的线程池到底是谁、在什么时候、靠什么机制回收的？
2. **如果某个线程池在倒计时关闭的瞬间，又突然有新 Actor 注册进来，怎么防止“刚关掉、任务却被拒绝”？** 为什么两次拒绝还要再触发退避重试？
3. **Java 25 来了，Tapio 里 `executor = "virtual-thread-executor"` 和 `virtualize = on` 到底有什么区别？** 什么时候才真正需要 `--add-opens java.base/java.lang=ALL-UNNAMED`？

---

## 一、继承链与注册表：从 `BatchingExecutor` 到 `PinnedDispatcher`

打开 [AbstractMessageDispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/AbstractMessageDispatcher.java)、[MessageDispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/MessageDispatcher.java)、[Dispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Dispatcher.java) 和 [PinnedDispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/PinnedDispatcher.java)，整条调度引擎的职责分层一目了然：

```mermaid
classDiagram
    class Executor {
        <<interface>>
        +execute(Runnable)
    }
    class BatchingExecutor {
        <<abstract>>
        -ThreadLocal~AbstractBatch~ _tasksLocal
        -ThreadLocal~BlockContext~ _blockContext
        +execute(Runnable)
        +batchable(Runnable)
    }
    class AbstractMessageDispatcher {
        <<abstract>>
        ~VarHandle shutdownScheduleHandle
        ~VarHandle inhabitantsHandle
    }
    class MessageDispatcher {
        <<abstract>>
        +UNSCHEDULED = 0
        +SCHEDULED = 1
        +RESCHEDULED = 2
        -volatile long _inhabitantsDoNotCallMeDirectly
        -volatile int _shutdownScheduleDoNotCallMeDirectly
        +attach(ActorCell)
        +detach(ActorCell)
        +register(ActorCell)
        +unregister(ActorCell)
    }
    class Dispatcher {
        -volatile LazyExecutorServiceDelegate executorServiceDelegate
        -boolean isVirtualized
        +dispatch(ActorCell, Envelope)
        +systemDispatch(ActorCell, SystemMessage)
        +registerForExecution(Mailbox, boolean, boolean)
        +executeTask(TaskInvocation)
        +shutdown()
    }
    class PinnedDispatcher {
        -volatile ActorCell owner
    }

    Executor <|.. BatchingExecutor
    BatchingExecutor <|-- AbstractMessageDispatcher
    AbstractMessageDispatcher <|-- MessageDispatcher
    MessageDispatcher <|-- Dispatcher
    Dispatcher <|-- PinnedDispatcher
```

- **`BatchingExecutor`**：负责当前线程内嵌套 `Batchable` 任务的合并与异常/阻塞重投（详见第 02 篇）。
- **`AbstractMessageDispatcher`**：由于 Java 单继承限制，把上游 mixin 合并在这里，专职通过 `MethodHandles.privateLookupIn` 持有 `shutdownScheduleHandle` 和 `inhabitantsHandle` 两个 `VarHandle`。
- **`MessageDispatcher`**：统一承载 `inhabitants` 计数、`attach`/`detach`、`suspend`/`resume`、`unbatchedExecute`（包装 `TaskInvocation`）与三态 CAS 延迟关闭。
- **`Dispatcher`**：接管具体的 `LazyExecutorServiceDelegate`、邮箱创建、消息入队、提交与拒绝退避重试。
- **`PinnedDispatcher`**：固定单线程 + 独占 `owner` 语义。

### 1.1 `Dispatchers` 注册表与别名解析

[Dispatchers.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Dispatchers.java) 负责按配置 ID 查找与创建调度器，内置三个核心 ID：
- `DefaultDispatcherId`（`tapio.actor.default-dispatcher`）
- `DefaultBlockingDispatcherId`（`tapio.actor.default-blocking-io-dispatcher`）
- `InternalDispatcherId`（`tapio.actor.internal-dispatcher` —— 构造 `Dispatchers` 时立即初始化，专供 `/`, `/user`, `/system` 等内置 Guardian 与 `EventStreamUnsubscriber` 使用，避免用户代码把业务线程池堵死后连系统心跳和关机消息都跑不动）

配置值支持字符串别名（如 `my-alias = "tapio.actor.default-dispatcher"`），递归解析深度上限 `MaxDispatcherAliasDepth = 20`，防止循环引用。缓存的是 `MessageDispatcherConfigurator` 而非 `MessageDispatcher` 本身：
- **`DispatcherConfigurator`**（[DispatcherConfigurator.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/DispatcherConfigurator.java)）：构造时创建唯一 `Dispatcher` 实例，每次 `dispatcher()` 返回同一个共享实例。
- **`PinnedDispatcherConfigurator`**：每次 `dispatcher()` 都创建**全新的** `PinnedDispatcher` 实例——哪怕是通过别名查找，也会拿到独立单线程！

---

## 二、`inhabitants` 与三态 CAS 延迟关闭

现在揭开第一个问题：**`Dispatchers` 不批量关线程池，是谁回收它们的？**

答案是 `MessageDispatcher` 的 `inhabitants`（居民计数）与 `UNSCHEDULED / SCHEDULED / RESCHEDULED` 三态延迟关闭机制。

### 2.1 谁算“居民”（`inhabitants`）？

打开 [MessageDispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/MessageDispatcher.java)，只有两个地方增加 `inhabitants`：
1. **已注册的 Actor**：`attach(actor)` 调用 `register(actor)` → `addInhabitants(+1)`；`detach(actor)` 调用 `unregister(actor)` → `addInhabitants(-1)`，同时把旧 mailbox 原子换成全系统唯一的 `deadLetterMailbox()`，并执行 `becomeClosed()` 与 `cleanUp()`。
2. **正在执行的普通 `Runnable`（`TaskInvocation`）**：`unbatchedExecute(r)` 在提交前 `addInhabitants(+1)`，在任务结束的 `taskCleanup` 里或提交异常的 `catch` 块里 `addInhabitants(-1)`。

注意：普通消息投递 `dispatch` **不会**增加 `inhabitants`，因为 Actor 已经在 `attach` 时计过一次数了；但如果计数意外跌破 `0`，框架会立刻抛出 `"ACTOR SYSTEM CORRUPTED!!! A dispatcher can't have less than 0 inhabitants!"`。

### 2.2 三态延迟关闭状态机

当某个 Actor `detach` 或某个 `TaskInvocation` 结束导致 `inhabitants` 归零时，就会触发 `ifSensibleToDoSoThenScheduleShutdown()`：

```java
// MessageDispatcher.java
private final void ifSensibleToDoSoThenScheduleShutdown() {
    while (inhabitants() <= 0) {
        int schedule = shutdownSchedule();
        switch (schedule) {
            case UNSCHEDULED -> {
                if (updateShutdownSchedule(UNSCHEDULED, SCHEDULED)) {
                    scheduleShutdownAction();
                    return;
                }
            }
            case SCHEDULED -> {
                if (updateShutdownSchedule(SCHEDULED, RESCHEDULED)) return;
            }
            case RESCHEDULED -> {
                return;
            }
            default -> throw new IllegalArgumentException(
                    "Unexpected shutdown schedule marker: " + schedule);
        }
        Thread.onSpinWait();
    }
}
```

为什么要搞三个状态而不是简单的布尔值 `isScheduled`？设想一个高频短命 Actor 的场景：`t=0` 时居民归零，安排了 `shutdown-timeout`（默认 `1s`）后关闭；`t=0.5s` 时来了个新 Actor 又立刻退出！如果只有布尔值，`t=1.0s` 时旧的关闭动作触发就会把刚闲置 `0.5s` 的线程池提前杀掉。

有了 `RESCHEDULED` 就丝滑了：

```mermaid
stateDiagram-v2
    [*] --> UNSCHEDULED: 初始 (0)
    UNSCHEDULED --> SCHEDULED: inhabitants 归零 / 安排 shutdownTimeout 定时任务
    SCHEDULED --> RESCHEDULED: 定时任务未触发前再次归零
    RESCHEDULED --> SCHEDULED: 定时任务触发 / 重新安排一次完整 shutdownTimeout
    SCHEDULED --> UNSCHEDULED: 定时任务触发 / 若 inhabitants == 0 则 shutdown()
```

还有两个细节堪称满分：
- `shutdownAction` 实现了 `Scheduler.TaskRunOnClose`。这意味着即使 `ActorSystem` 终止时 `shutdownTimeout` 还没到点，`Scheduler` 关闭也会主动执行所有待决的 `TaskRunOnClose`，确保所有线程池被干净释放！如果 `Scheduler` 已经关闭导致 `scheduleOnce` 抛 `IllegalStateException`，则当场直接 `shutdown()` 并复位为 `UNSCHEDULED`。
- 真正调度 `shutdownAction` 时传入的是一个**同步 `ExecutionContext`**，其 `reportFailure` 回传给当前 `MessageDispatcher.this.reportFailure(t)`，避免关闭阶段异常逃逸到线程默认处理器。

### 2.3 `LazyExecutorServiceDelegate`：惰性创建与原地重建

[Dispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Dispatcher.java) 与 [ExecutorServiceDelegate.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/ExecutorServiceDelegate.java) 把关闭后的“起死回生”做得极其优雅：

```java
@Override
public void shutdown() {
    LazyExecutorServiceDelegate newDelegate = executorServiceDelegate.copy();
    LazyExecutorServiceDelegate es = (LazyExecutorServiceDelegate) esUpdater.getAndSet(this, newDelegate);
    es.shutdown();
}
```

1. **惰性创建**：刚 `new Dispatcher(...)` 时并不会创建底层线程池；只有第一次提交 `Mailbox` 或 `TaskInvocation` 调用 `executor()` 时，才在 DCL `synchronized (this)` 里调用 `factory.createExecutorService()`。
2. **先换后关**：`shutdown()` **先用 `AtomicReferenceFieldUpdater.getAndSet` 原子换入一个全新的未初始化 `newDelegate`，再关闭旧的 `es`**。这样一来，旧池子优雅退场，而哪怕一纳秒后又有新 Actor `attach` 进来，也只会触发 `newDelegate` 延迟创建一座崭新的线程池，完全不需要重建 `Dispatcher` 对象！

---

## 三、Executor 装配、`SaneRejectedExecutionHandler` 与两次拒绝重试

### 3.1 `ForkJoinExecutorConfigurator`（含 JDK 25 `minimum-runnable`）

[ForkJoinExecutorConfigurator.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/ForkJoinExecutorConfigurator.java) 的核心参数映射非常直接：
- **并行度**：`min(max(ceil(availableProcessors * factor), minimum), maximum)`（复用 `ThreadPoolConfig.scaledPoolSize`）
- **`task-peeking-mode`**：`"FIFO"` 映射为 `asyncMode = true`，`"LIFO"` 映射为 `asyncMode = false`
- **JDK 25 `minimum-runnable`**：看源码里的静态方法 `resolveMinimumRunnable`：

```java
static int resolveMinimumRunnable(int configured, int parallelism, int jdkMajorVersion) {
    if (configured >= 0) return configured;
    return jdkMajorVersion >= 25 ? Math.min(8, Math.max(1, parallelism / 2)) : 1;
}
```

当配置为负数（自动模式）时，在 JDK 25+ 上会解析为 `min(8, max(1, parallelism / 2))`，而在旧 JDK 上回退为 `1`；非负数则原样透传给 `ForkJoinPool`。
- **`TapioForkJoinPool`**：继承 `ForkJoinPool` 并实现 [LoadMetrics.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/LoadMetrics.java)（`atFullThrottle()` 判断 `getActiveThreadCount() >= getParallelism()`）。提交时如果已经是 `ForkJoinTask<?>` 就原样透传，否则包一层 `TapioForkJoinTask`，在 `exec()` 捕获 `InterruptedException` 时恢复中断并返回 `false`，其他异常先交由当前线程的 `UncaughtExceptionHandler` 再抛出。

### 3.2 `ThreadPoolExecutorConfigurator` 与 `SaneRejectedExecutionHandler`

[ThreadPoolExecutorConfigurator.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/ThreadPoolExecutorConfigurator.java) 支持两种池大小模式：`fixed-pool-size` 或独立按 factor 缩放的 `core-pool-size-*` / `max-pool-size-*`；当 `task-queue-size > 0` 时才按 `task-queue-type` 创建有界 `array` 或 `linked` 队列，否则使用无界 `LinkedBlockingQueue`。

它的默认拒绝策略是 [SaneRejectedExecutionHandler.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/SaneRejectedExecutionHandler.java)：

```java
@Override
public void rejectedExecution(Runnable runnable, ThreadPoolExecutor executor) {
    if (executor.isShutdown()) throw new RejectedExecutionException("Shutdown");
    runnable.run();
}
```

逻辑直白到可爱：**如果池子只是暂时饱和（队列满了），就在提交线程原地执行（自然反压）；如果池子已经关闭，就抛 `RejectedExecutionException("Shutdown")`**——这正好配合上面 `Dispatcher.shutdown()` 的“先换后关”！

### 3.3 `Dispatcher` 的两次拒绝与指数退避重试

如果恰好在 `shutdown()` 原子换出旧 delegate 的极窄竞态窗口里，某条提交踩到了刚被关闭的旧池子，[Dispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Dispatcher.java) 会怎么处理？

- **`registerForExecution`**：
  1. 第一次抛 `RejectedExecutionException` → 立即重试一次 `executorService().execute(mbox)`（此时 `executorServiceDelegate` 通常已经换成了新池子，瞬间成功！）。
  2. 第二次还被拒 → 调用 `scheduleMailboxRetry(mbox, 1)`，**刻意保持 `Scheduled` 状态不放**（防止并发重复提交），在 `Scheduler` 定时器线程上按指数退避 `Math.min(10L << Math.min(attempt - 1, 5), 200L)` 毫秒重试（10ms → 20ms → 40ms → 80ms → 160ms → 200ms 封顶），并发布 `"registerForExecution was rejected twice!"`。只有当 `Scheduler` 也关闭无法再排期时，才调用 `mbox.setAsIdle()` 放弃并抛出 `e2`。
  3. 后续 `retryMailbox` 会在 `attempt >= 8` 且为 2 的幂次（或放弃时）打错误日志，避免洪峰刷屏。
- **`executeTask`**：连续两次拒绝后直接发布 `"executeTask was rejected twice!"`（注意 cause 保留的是第一次拒绝异常 `e`），并抛出第二次异常 `e2`。

### 3.4 `PinnedDispatcher` 与 `MonitorableThreadFactory`

[PinnedDispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/PinnedDispatcher.java) 继承 `Dispatcher`，但把 `throughput` 硬编码为 `Integer.MAX_VALUE`、`throughputDeadlineTime` 设为 `Duration.ZERO`，并强行把 `ThreadPoolConfig` 的 core/max pool size 锁死为 `(1, 1)`。

它通过一个 `volatile ActorCell owner` 维护独占关系：首次 `register` 绑定 `owner`，在 `owner` 注销前如果试图把第二个 Actor 注册进来，会直接抛出 `IllegalArgumentException("Cannot register to anyone but " + actor)`；`unregister` 后才把 `owner` 清空，允许新 Actor 接盘。

而所有线程池的线程都出自共享的 [MonitorableThreadFactory.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/MonitorableThreadFactory.java)：
- 通过 `withName(...)` 派生带 `<system>-<dispatcher-id>-<n>` 或 `<system>-scheduler-<n>` 前缀的工厂，但**共享同一个 `AtomicLong counter`**、daemon 属性、上下文类加载器与 `UncaughtExceptionHandler`（fatal 异常按 `tapio.jvm-exit-on-fatal-error` 决定退出 JVM 还是终止系统）。
- 内部 `TapioForkJoinWorkerThread` 实现了 [BlockContext.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/BlockContext.java)，配合 `TapioManagedBlocker` 调用 `ForkJoinPool.managedBlock(blocker)`，在工作线程遇到受控阻塞时允许 `ForkJoinPool` 弹性补偿新线程。

---

## 四、Java 25 虚拟线程专题：两条路线与 `--add-opens` 边界

来到这篇最激动人心的部分。Tapio 运行在 Java 25 上，[VirtualThreadSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/VirtualThreadSupport.java) 直接基于公开 API `Thread.ofVirtual()` 和 `Executors.newThreadPerTaskExecutor(vtFactory)` 构建虚拟线程支持（`isSupported = Runtime.version().feature() >= 21`）。

配置层提供**两条截然不同的接入路线**：

| 维度 | `executor = "virtual-thread-executor"`（[VirtualThreadExecutorConfigurator](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/VirtualThreadExecutorConfigurator.java)） | `fork-join-executor` / `thread-pool-executor` + `virtualize = on` |
| --- | --- | --- |
| 底层 carrier 调度器 | JVM 全局默认虚拟线程调度器（`VirtualThread.DEFAULT_SCHEDULER`） | Dispatcher **专属**的 `TapioForkJoinPool` 或 `ThreadPoolExecutor` |
| `--add-opens` 要求 | **无硬性要求**（未开启时仅发布 Warning，`LoadMetrics` 退化不可用） | **必需** `--add-opens java.base/java.lang=ALL-UNNAMED`（需反射写入 builder 内部 `scheduler` 字段） |
| 关闭时是否级联关池 | `cascadeShutdown = false`（绝不能关闭 JVM 默认调度器） | `cascadeShutdown = true`（等虚拟线程全部结束再关专属 carrier 池） |
| 命名形式 | `<prefix>-virtual-thread`（`start <= -1`）或 `<prefix>-virtual-thread-0...` | 同左（carrier 线程带 `-CarrierThread` 后缀） |
| `BatchingExecutor` 合批 | **关闭**（`Dispatcher.batchable` 返回 `false`） | **关闭**（`Dispatcher.batchable` 返回 `false`） |

```mermaid
flowchart LR
    Config{"executor 配置"} -->|"virtual-thread-executor"| VTE["VirtualThreadExecutorConfigurator\ncascadeShutdown = false"]
    Config -->|"fork-join-executor (virtualize=on)"| FJE["ForkJoinExecutorConfigurator\n专属 TapioForkJoinPool\ncascadeShutdown = true"]
    Config -->|"thread-pool-executor (virtualize=on)"| TPE["ThreadPoolExecutorConfigurator\n专属 ThreadPoolExecutor\ncascadeShutdown = true"]
    VTE --> VTS["VirtualThreadSupport.createVirtualized(...)"]
    FJE --> VTS
    TPE --> VTS
    VTS --> VES["VirtualizedExecutorService\nExecutors.newThreadPerTaskExecutor(vtFactory)"]
    VTS -.->|"反射 scheduler 字段 (需 --add-opens)"| FJE
    VTS -.->|"反射 scheduler 字段 (需 --add-opens)"| TPE
    VTS -.->|"仅读取 DEFAULT_SCHEDULER 做 LoadMetrics"| VTE
```

### 4.1 `VirtualizedExecutorService` 的级联关闭细节

在 [VirtualizedExecutorService.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/VirtualizedExecutorService.java) 中，当 `cascadeShutdown = true`（即 `virtualize = on` 模式）时，调用 `shutdown()` 不能立刻把底层的 carrier 池关掉——否则还在运行或刚 unpark 准备重新 mount 的虚拟线程会无家可归！

因此它用三个原子变量（`underlyingShutdownScheduled`、`underlyingShutdownNowRequested`、`underlyingShutdownState`）实现了一套严谨的级联关机：
1. 先关闭外层 `Executors.newThreadPerTaskExecutor`（不再接受新任务）。
2. 若外层尚未终止，启动一个名为 `"tapio-virtualized-executor-shutdown"` 的辅助虚拟线程，循环 `awaitTermination(Long.MAX_VALUE, NANOSECONDS)` 直到所有业务虚拟线程真正退出。
3. 最后通过 `underlyingShutdownState` CAS 确保底层 carrier 池只被关闭一次（若期间收到过 `shutdownNow()`，则升级执行 `underlying.shutdownNow()`）。

> [!WARNING]
> **避坑 `--add-opens` 边界**：在 Java 25 上，使用 `executor = "virtual-thread-executor"` 开箱即用，未加 `--add-opens java.base/java.lang=ALL-UNNAMED` 时只会记一条 `Warning` 告知 `LoadMetrics` 不可用；但如果你在 `fork-join-executor` 或 `thread-pool-executor` 上开启 `virtualize = on`，`VirtualThreadSupport.newVirtualThreadFactory` 必须通过 `ClassValue<VarHandle>` 访问 `Thread.Builder.OfVirtual` 实现类的私有 `scheduler` 字段，缺失 `--add-opens` 会直接抛出 `UnsupportedOperationException("Failed to create virtual thread factory")`！

> [!NOTE]
> 在 [VirtualThreadSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/VirtualThreadSupport.java) 当前实现中，当 `start > -1` 时，`builder.name(prefix + "-virtual-thread-", 0L)` 固定从 `0L` 开始编号（而不是使用传入的具体 `start` 数值）。另外，因为 `isVirtualized` 为 `true` 时 `Dispatcher.batchable` 恒返回 `false`，虚拟线程模式下所有 `Mailbox` 任务都独立提交到各自虚拟线程，避免合批引入跨 Actor 尾延迟。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [AbstractMessageDispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/AbstractMessageDispatcher.java) / [MessageDispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/MessageDispatcher.java) | `dispatch/AbstractMessageDispatcher.java`、`dispatch/AbstractDispatcher.scala` | 用继承 `BatchingExecutor` 替代 Scala trait mixin；保留 `UNSCHEDULED`/`SCHEDULED`/`RESCHEDULED` 三态 `VarHandle` CAS 与 `TaskRunOnClose`。 |
| [Dispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Dispatcher.java) / [ExecutorServiceDelegate.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/ExecutorServiceDelegate.java) | `dispatch/Dispatcher.scala`、`dispatch/AbstractDispatcher.scala` | `LazyExecutorServiceDelegate` 用 `AtomicReferenceFieldUpdater` 原子换入新副本；`registerForExecution` 两次拒绝后增加 `scheduleMailboxRetry` 退避重试。 |
| [PinnedDispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/PinnedDispatcher.java) | `dispatch/PinnedDispatcher.scala` | 锁死 `(1, 1)` 单线程与 `Integer.MAX_VALUE` throughput；保留 `owner` 独占校验与注销重绑语义。 |
| [Dispatchers.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Dispatchers.java) | `dispatch/Dispatchers.scala` | 别名深度上限 20；保留 `registerConfigurator` 与 `from`；默认构造时即初始化唯一的 `internalDispatcher`。 |
| [ForkJoinExecutorConfigurator.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/ForkJoinExecutorConfigurator.java) | `dispatch/ForkJoinExecutorConfigurator.scala` | 实现 JDK 25 `minimum-runnable` 负数自动解析规则；`TapioForkJoinPool` 实现 `LoadMetrics`。 |
| [ThreadPoolExecutorConfigurator.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/ThreadPoolExecutorConfigurator.java) / [SaneRejectedExecutionHandler.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/SaneRejectedExecutionHandler.java) | `dispatch/ThreadPoolBuilder.scala` | 保留 `linked`/`array` 队列选择与饱和回退提交线程执行语义。 |
| [VirtualThreadExecutorConfigurator.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/VirtualThreadExecutorConfigurator.java) / [VirtualizedExecutorService.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/VirtualizedExecutorService.java) / [VirtualThreadSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/VirtualThreadSupport.java) | `dispatch/VirtualThreadSupport.scala`、`dispatch/VirtualizedExecutorService.scala` | 直接使用 Java 25 公开 `Thread.ofVirtual()` 与 `Executors.newThreadPerTaskExecutor`；绑定自定义 `scheduler` 仍按上游要求 `--add-opens java.base/java.lang=ALL-UNNAMED`。 |
| [MonitorableThreadFactory.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/MonitorableThreadFactory.java) / [LoadMetrics.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/LoadMetrics.java) | `dispatch/AbstractDispatcher.scala`、`dispatch/ForkJoinExecutorConfigurator.scala` | `TapioForkJoinWorkerThread` 已实现 `BlockContext` + `TapioManagedBlocker`（`ForkJoinPool.managedBlock`）。 |

## 读完源码的实战直觉与避坑指南

1. **绝不要把阻塞 I/O（JDBC、同步 HTTP、长 `sleep`）放进 `default-dispatcher` 或 `internal-dispatcher`**：前者的 `ForkJoinPool` 会被占满拖慢整个系统的非阻塞 Actor，后者一旦堵死会导致 Guardian 无法处理 `Supervise` / `Terminate`。阻塞操作请隔离到 `default-blocking-io-dispatcher`、`PinnedDispatcher` 或 `virtual-thread-executor`。
2. **不要试图自己保存 `ExecutorService` 引用并手动 `shutdown()`**：`Dispatcher` 通过 `LazyExecutorServiceDelegate` 原子换代管理底层池；正确的做法是调整 `shutdown-timeout` 并依赖 `inhabitants` 归零自动回收。
3. **批量短命 Actor 频繁创建销毁时，适当调大 `shutdown-timeout`**：否则线程池刚建起来又因为 `inhabitants` 瞬间归零而在 1 秒后反复销毁重建，白白浪费线程创建开销。
4. **选虚拟线程先问自己要不要强隔离**：绝大多数 I/O 密集 Actor 直接用 `executor = "virtual-thread-executor"` 即可，零 JVM 启动参数负担；只有确实需要限制 carrier 线程并发度时，再选 `virtualize = on` 并记得在启动脚本里加上 `--add-opens java.base/java.lang=ALL-UNNAMED`。

---

到这里，我们已经打通了“启动树 → 邮箱状态机 → 调度引擎”的正常执行主干。下一篇，我们直面分布式与并发编程里最迷人的哲学——**Let It Crash**：当 Actor 在业务代码里炸出一颗异常，框架是如何一步步挂起子孙、上报父亲、走完三态系统消息暂存、并在不破坏消息顺序的情况下完成 `preRestart` / `newActor` / `postRestart` 或彻底的 `DeathWatch` 通知？

[返回总目录](README.md) | [上一篇：02 · 一条消息的奇幻漂流](02-mailbox-and-message-dispatch.md) | [下一篇：04 · Let It Crash 的真相](04-supervision-fault-handling-and-deathwatch.md)
