[返回总目录](README.md) | [上一篇：04 · Let It Crash 的真相](04-supervision-fault-handling-and-deathwatch.md) | [下一篇：06 · 可观测与优雅退场](06-eventstream-logging-and-coordinated-shutdown.md)

# 05 · 时间轮、模式与工具箱：Scheduler、ask/pipe、Stash、Timers、FSM 与熔断

前四篇我们已经把本地 Classic Actor 的骨架搭了起来：消息如何进邮箱、Dispatcher 如何调度、`ActorCell` 如何执行，以及失败时监督树和 DeathWatch 如何介入。但真要把 Actor 用进业务系统，立刻就会碰到一批高频问题：怎么定时发消息而不把线程池拖垮？在无阻塞世界里怎么实现"请求-响应"和超时？状态未就绪时收到消息怎么办？子节点老是崩溃怎么避免疯狂重启把下游打挂？

这一篇我们顺着 Tapio 源码，把 `tapio-actor` 里最常用的一组运行时组件和交互模式一次拆透。

## 带着问题读源码

在翻开代码之前，先带着三个直击本质的问题：

1. **成千上万个定时任务同时存在时，为什么 Actor 框架不用 `ScheduledThreadPoolExecutor` 的最小堆，而偏爱哈希时间轮？** 插入、取消和触发的成本到底藏在哪个数据结构里？
2. **Actor 世界只有异步 `tell`，`Patterns.ask` 是怎么凭空变出一个"能超时、能防泄漏、还不需要加锁"的 `CompletionStage` 的？** 如果回复迟到了，它去了哪里？
3. **当 Actor 支持重启（`restart`）、暂存（`stash`）、退避重启和熔断保护时，它们各自靠什么小巧的令牌或状态机，避免"旧时代的幽灵消息"和"锁竞争"？**

---

## 一、`LightArrayRevolverScheduler`：用位掩码转动的时间轮

先看抽象入口 [Scheduler.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Scheduler.java)。它把调度拆成两种周期语义：

- `scheduleWithFixedDelay`：下一次延迟从**本次任务执行完**才开始算，不补偿耗时；如果前一次任务抛异常或目标 Actor 已终止（`internal.isTerminated()`），直接抛出 `SchedulerException` 停止后续调度。
- `scheduleAtFixedRate`：委托给子类 `protected abstract Cancellable schedule(...)`，记录理想截止时间 `nextDeadline`，每次跑完计算 `driftNanos = clock() - nextDeadline.getAndAdd(interval.toNanos())`，下一轮延迟取 `Math.max(interval.toNanos() - driftNanos, 1)`，从而补偿执行耗时与调度抖动。

两种模式共用 `Scheduler.AtomicCancellable`（继承 `AtomicReference<Cancellable>`），用 `null` 代表"已取消"：每轮重新调度成功后调用 `swap(replacement)`，如果期间并发调用了 `cancel()`，发现当前值为 `null`，就立刻把刚换进来的新句柄也 `cancel()` 掉，杜绝"边取消边重生"的竞态。

默认实现 [LightArrayRevolverScheduler.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LightArrayRevolverScheduler.java)（简称 LARS）维护一个长度为 2 的幂次方的数组 `TaskQueue[] wheel`（默认 `tapio.scheduler.ticks-per-wheel = 512`、`tick-duration = 10ms`、`shutdown-timeout = 5s`）。构造时会强制校验 `(wheelSize & (wheelSize - 1)) != 0`，因为定位槽位直接靠位掩码 `futureTick & wheelMask` 完成，而不需要昂贵的取模。在 Windows 上最小 `tick-duration` 会被抬高到 `10ms`（其他平台为 `1ms`），若开启 `tapio.scheduler.error-on-tick-duration-verification-failed` 则直接抛 `IllegalArgumentException`。

```mermaid
flowchart LR
    subgraph Producers["业务线程 / Dispatcher"]
        S1["scheduleOnce(delay, task, executor)"]
        S2["schedule(interval, task, executor)"]
    end

    Q["TaskQueue queue (AbstractNodeQueue 无锁 MPSC)"]
    S1 -->|"O(1) queue.add(holder)"| Q
    S2 -->|"O(1) queue.add(holder)"| Q

    subgraph TimerThread["单定时线程 Timer.nextTick()"]
        CQ["checkQueue(time)：计算 futureTick 与剩余轮数"]
        W["wheel[futureTick & wheelMask] 任务桶数组"]
        SP["spareTaskQueue 复用桶"]
        EX["到期执行 holder.executeTask()"]
    end

    Q -->|"sleepTime > 0 时批量排空"| CQ
    CQ -->|"ticks == 0 立即执行"| EX
    CQ -->|"ticks > 0 挂入槽位"| W
    W -->|"tick 到期：ticks >= wheelSize 减轮放回"| SP
    W -->|"ticks < wheelSize"| EX
    EX -->|"executor.execute(current)"| Target["目标 Executor（非 timer 线程）"]
```

核心推进循环就在内部类 `Timer.nextTick()` 里（摘录自 [LightArrayRevolverScheduler.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LightArrayRevolverScheduler.java#L353-L386)）：

```java
private void nextTick() {
    for (;;) {
        long time = clock();
        long sleepTime = start + totalTick * tickNanos - time;
        if (sleepTime > 0) {
            checkQueue(time);
            waitNanos(sleepTime);
        } else {
            int bucket = tick & wheelMask;
            TaskQueue tasks = wheel[bucket];
            TaskQueue putBack = spareTaskQueue;
            AbstractNodeQueue.Node<TaskHolder> node;
            while ((node = tasks.pollNode()) != null) {
                TaskHolder task = node.value;
                if (!task.isCancelled()) {
                    if (task.ticks >= wheelSize) {
                        task.ticks -= wheelSize;
                        putBack.addNode(node);
                    } else {
                        task.executeTask();
                    }
                }
            }
            wheel[bucket] = putBack;
            spareTaskQueue = tasks;
            tick++;
            totalTick++;
        }
        CompletableFuture<List<TaskHolder>> stop = stopped.get();
        if (stop != null) {
            completeStop(stop);
            return;
        }
    }
}
```

这段不到 35 行的循环藏着四个精巧的工程取舍：

1. **生产者与消费者解耦**：外部线程调用 `schedule(...)` 时根本不碰 `wheel` 数组，只是把 `TaskHolder` 丢进基于 `AbstractNodeQueue` 的无锁 MPSC 队列 `queue`；只有单个 `Timer` 线程负责把新节点搬进 `wheel[futureTick & wheelMask]`，因此 `wheel` 本身完全无需加锁。
2. **复用节点与空桶**：`pollNode()` 和 `addNode(node)` 直接搬运 `AbstractNodeQueue.Node<TaskHolder>`，一轮过后把清空的 `tasks` 赋值给 `spareTaskQueue` 和 `putBack` 交换，整个高频调度路径几乎零临时对象分配。
3. **CAS 状态位实现无锁取消**：`TaskHolder` 用 `VarHandle`（`taskHandle`）原子替换 `task` 字段，两个静态哨兵 `CancelledTask` 和 `ExecutedTask` 表示终态。调用 `cancel()` 只是 CAS 把 `task` 换成 `CancelledTask`，并不去遍历删除桶里节点——等指针转到那个槽位时自然被 `!task.isCancelled()` 丢弃。而且如果任务实现了 `SchedulerTask`，成功取消后还会把 `cancelled()` 派发到 `executionContext`。
4. **关闭时的 `TaskRunOnClose` 语义**：`close()` 通过 `stopped.compareAndSet(null, tasks)` 通知定时线程停止。定时线程退出前调用 `clearAll()` 把所有桶和 `queue` 里的剩余任务收集回 `CompletableFuture`，**调用线程只执行实现了 `Scheduler.TaskRunOnClose` 的内部任务**，普通业务任务直接丢弃。另外若定时线程意外抛出异常且系统尚未停止，LARS 会记录 `"exception on LARS’ timer thread"` 并尝试拉起新的 timer 线程自愈。

> [!TIP]
> `roundUp(delay.toNanos())` 会把正延迟向上对齐到 `tickNanos` 的整数倍，而 `delayNanos <= 0` 时会直接 `executor.execute(runnable)` 并返回不可取消的 `NotCancellable`。因此别期待 LARS 提供亚毫秒级精确定时，它追求的是高吞吐、低抖动与 `O(1)` 的插入/取消成本。

再看看 `TaskHolder` 是怎么用 `VarHandle` 把"执行"和"取消"压缩成一个原子操作的（摘录自 [LightArrayRevolverScheduler.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LightArrayRevolverScheduler.java#L418-L460)）：

```java
private Runnable extractTask(Runnable replaceWith) {
    for (;;) {
        Runnable current = task;
        if (current == ExecutedTask || current == CancelledTask) return current;
        if (taskHandle.compareAndSet(this, current, replaceWith)) return current;
    }
}

private boolean executeTask() {
    Runnable current = extractTask(ExecutedTask);
    if (current == ExecutedTask || current == CancelledTask) return false;
    try {
        executionContext.execute(current);
        return true;
    } catch (Throwable error) {
        if (error instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return false;
        }
        ActorCell.rethrowIfFatal(error);
        reportFailure(executionContext, error);
        return false;
    }
}
```

这里有两个容易被忽略的细节：第一，真正的任务体永远不会在 `Timer` 线程上运行，而是通过 `executionContext.execute(current)` 投递出去——这样就算某个任务阻塞了，也不会拖死整个时间轮的 tick 推进；第二，`checkMaxDelay` 限制 `delayNanos / tickNanos <= Integer.MAX_VALUE`，在默认 `10ms` tick 下最大单次延迟约 248 天，超过直接抛 `IllegalArgumentException`。

另外，`waitNanos(long nanos)` 在 Windows 上会把休眠粒度向上取整到 `10ms`（其他平台为 `1ms`），这正是构造器里按平台设置最小 `tick-duration` 的原因。而当 `ActorSystemImpl.start()` 在首位调用 `registerOnTermination(this::stopScheduler)` 时，因为终止回调是 LIFO 执行，用户注册的终止回调先跑完后，`LightArrayRevolverScheduler.close()` 才会停止定时线程并仅运行剩余的 `TaskRunOnClose` 任务。

---

## 二、`Patterns` 工具箱：`ask`、`pipe`、`gracefulStop` 与 `RetrySupport`

### 1. `Patterns.ask` 与 `PromiseActorRef`：一次性的无锁代理

在 Actor 模型里没有同步 RPC，[Patterns.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/Patterns.java) 的 `ask` 经由 [AskableActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/AskableActorRef.java) 分派：

- 目标不是 `InternalActorRef` 或 `timeout` 非正：直接返回 `CompletableFuture.failedStage(IllegalArgumentException)`。
- 目标已终止（`ref.isTerminated()`）：**依然会按普通投递路径发送一次消息**（以便触发死信观测），同时立刻返回以 `AskTimeoutException` 失败的 `CompletionStage`。
- 正常路径：构造临时引用 [PromiseActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/PromiseActorRef.java)，以它作为 `sender` 发送消息。

```mermaid
sequenceDiagram
    participant Caller as 调用方
    participant Ask as AskableActorRef
    participant Prom as PromiseActorRef
    participant Sched as Scheduler
    participant Target as 目标 Actor
    participant DL as DeadLetters

    Caller->>Ask: ask(target, msg, timeout)
    Ask->>Prom: PromiseActorRef.apply(...)
    Prom->>Sched: scheduleOnce(timeout, 超时回调)
    Ask->>Target: target.tell(msg, prom)
    alt 按时收到首个回复
        Target->>Prom: tell(reply / Status.Success / Status.Failure, target)
        Prom->>Prom: result.complete(...) / completeExceptionally(...)
        Prom-->>Caller: whenComplete 触发 stop() + task.cancel()
    else 超时先到
        Sched->>Prom: result.completeExceptionally(AskTimeoutException)
        Prom-->>Caller: whenComplete 触发 stop()
        Target-->>Prom: 迟到的回复
        Prom->>DL: deadLetterReply(msg, sender)
    end
```

`PromiseActorRef` 继承 `MinimalActorRef`，是整个 Tapio 里并发设计最克制的类之一：

- **路径延迟注册**：大多数本地 `ask` 压根不需要查 `tempContainer` 哈希表。只有首次有人调用 `path()` 时，才通过 [AbstractPromiseActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/AbstractPromiseActorRef.java) 定义的 `VarHandle`（`stateHandle`）把 `state` 从 `null` CAS 成 `Registering`，调用 `provider.tempPath(refPathPrefix)` 并 `registerTempActor`；如果在 `stop()` 之后才有人读 `path()`，它只分配路径、不再注册（状态变为 `StoppedWithPath`），彻底避免临时表泄漏。
- **`Status` 自动解包**：`tell` 里用 Java 25 模式匹配 `switch` 处理 `Status.Success`（解包值完成）、`Status.Failure`（用异常原因失败）和普通对象；若 `result.complete` 返回 `false`（重复回复或超时后迟到回复），立即把消息转给 `provider.deadLetters()`。
- **Watch 支持**：`watchedBy` 是一个 `volatile Set<ActorRef>`，靠 `watchedByHandle` 做 copy-on-write CAS。一旦 `stop()` 把它置为 `null`，任何后来到达的 `Watch` 系统消息都会立刻回发 `DeathWatchNotification(this, true, false)`。

再看 `PromiseActorRef.stop()` 的四态转移（摘录自 [PromiseActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/PromiseActorRef.java#L254-L280)）：

```java
@Override
public void stop() {
    for (;;) {
        Object current = state;
        if (current == null) {
            if (stateHandle.compareAndSet(this, null, Stopped)) {
                ensureCompleted();
                return;
            }
        } else if (current instanceof ActorPath path) {
            if (stateHandle.compareAndSet(this, path, new StoppedWithPath(path))) {
                try {
                    ensureCompleted();
                } finally {
                    provider.unregisterTempActor(path);
                }
                return;
            }
        } else if (current == Stopped || current instanceof StoppedWithPath) {
            return;
        } else if (current == Registering) {
            Thread.onSpinWait();
        } else {
            throw new IllegalStateException("Unexpected state: " + current);
        }
    }
}
```

这里最精妙的是 `Registering` 过渡态配合 `Thread.onSpinWait()`：如果线程 A 刚准备向 `tempContainer` 注册临时路径，线程 B 此时因为收到回复触发 `stop()`，线程 B 会短暂自旋等待注册完成并进入 `ActorPath` 状态，然后再把它 CAS 成 `StoppedWithPath(path)` 并执行 `provider.unregisterTempActor(path)`——**绝对不会出现"刚注销完又被迟到的注册写回临时表"的泄漏竞态**。

### 2. `pipe`、`gracefulStop` 与 `RetrySupport`

- **`PipeToSupport`**（[PipeToSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/PipeToSupport.java)）：把外部 `CompletionStage` 的结果安全导回 Actor 邮箱，成功发原值，失败包成 `Status.Failure(failure)` 发送，避免在异步回调里直接触碰 Actor 内部可变状态。
  > [!NOTE]
  > 读源码可以看到一个真实的移植细节：`PipeableCompletionStage` 构造时保存了 `executor` 字段，但 `to(...)` 目前调用的是 `future.whenComplete(...)`（在完成线程直接执行投递），并未切换为 `whenCompleteAsync(..., executor)`。投递本身是线程安全的 `tell`，但若依赖特定 `executor` 调度回调行为时需留意这一点。
- **`GracefulStopSupport`**（[GracefulStopSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/GracefulStopSupport.java)）：复用了 `PromiseActorRef` 的 `Watch` 能力——创建一个临时 `PromiseActorRef`，先发 `new Watch(internalTarget, ref)`，再发停止消息（默认 `PoisonPill.getInstance()`）。当目标终止发出 `Terminated` 时，`PromiseActorRef.sendSystemMessage` 把它转成自身 `tell`，完成 `Boolean.TRUE`；超时或异常则在 `handle` 中补发 `Unwatch` 清理监视关系。
- **`RetrySupport`**（[RetrySupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/RetrySupport.java)）：除了支持立即重试、固定延迟和自定义谓词/延迟函数，还提供被 `BackoffSupervisor` 复用的核心退避公式 `calculateDelay`：
  `rnd = 1.0 + ThreadLocalRandom.current().nextDouble() * randomFactor`，`baseNanos = minBackoff.toNanos() * Math.pow(2.0, restartCount)`，取 `Math.min(maxNanos, baseNanos) * rnd`，若结果非有限或溢出 `Long.MAX_VALUE` 则钳位到 `maxBackoff`。另外在 `handleAsync` 中会先解包 `CompletionException` 再用 `NonFatal.apply` 过滤致命错误，防止把 `OutOfMemoryError` 也拿来重试。

---

## 三、`ActorSelection`、`Glob` 与 `Identify`：动态寻址与通配扇出

与指向具体 Actor 实例（带 UID）的 `ActorRef` 不同，[ActorSelection.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSelection.java) 只保存一个 `anchor`（锚点 `InternalActorRef`）和一份编译好的路径元素列表 `List<SelectionPathElement>`：`SelectChildName`、`SelectParent`（`..`）和 `SelectChildPattern`（包含 `*` 或 `?`）。

每次 `tell` 都会调用静态方法 `deliverSelection` **现场遍历当时的 Actor 树**：

- 如果当前节点不是 `ActorRefWithCell`（例如远端引用或虚拟容器），直接把剩下的路径切片连同 `wildcardFanOut` 标记打包成 `ActorSelectionMessage` 转发出去。
- 遇到 `SelectChildPattern` 时，调用 [Glob.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/util/Glob.java) 的无递归双指针算法（记录回溯点 `starP` / `starI`，最坏不会爆栈）匹配子节点。
- 如果匹配为空，**只有当 `!selection.wildcardFanOut()` 时**才会构造 `EmptyLocalActorRef` 触发死信；通配扇出时某些分支找不到匹配子节点是正常现象，不会产生死信噪音。
- 当你想把动态路径解析成稳定引用时，调用 `resolveOne(Duration timeout)`：底层就是 `Patterns.ask(this, new Identify(null), timeout)`，收到 `ActorIdentity` 且 `ref().isPresent()` 时完成，否则统一失败为 `ActorNotFound`。

---

## 四、`TimerSchedulerImpl` 与 `StashSupport`：对抗过期消息与乱序消息

### 1. `TimerSchedulerImpl`：双令牌封印"幽灵定时器"

在 Actor 中直接调 `scheduler.scheduleOnce` 有个经典坑：你取消了定时任务，但到期消息其实**已经塞进你的邮箱排队了**；或者 Actor 发生了 `restart`，新实例收到了旧实例发出的定时消息。

[TimerSchedulerImpl.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/TimerSchedulerImpl.java) 用两个字段彻底封死了这两类漏洞：

- 每次启动新定时器，先把同 `key` 的旧任务取消，再递增 `timerGen` 生成新代际号。
- 根据用户消息是否实现 `NotInfluenceReceiveTimeout`，分别包装成 `NotInfluenceReceiveTimeoutTimerMsg` 或 `InfluenceReceiveTimeoutTimerMsg`（两者均实现 `NoSerializationVerificationNeeded`，且投递时 `sender` 为 `ActorRef.noSender`），携带 `(key, generation, owner)`。
- 邮箱派发前由 `interceptTimerMsg` 核验三关（摘录自 [TimerSchedulerImpl.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/TimerSchedulerImpl.java#L180-L199)）：

```java
public Optional<Object> interceptTimerMsg(TimerMsg timerMsg) {
    Timer timer = timers.get(timerMsg.key());
    if (timer == null) {
        log.debug("Received timer [{}] that has been removed, discarding", timerMsg.key());
        return Optional.empty();
    }
    if (timerMsg.owner() != this) {
        log.debug("Received timer [{}] from old restarted instance, discarding", timerMsg.key());
        return Optional.empty();
    }
    if (timerMsg.generation() == timer.generation()) {
        if (!timer.repeat()) {
            timers.remove(timer.key());
        }
        return Optional.ofNullable(timer.msg());
    }
    log.debug("Received timer [{}] from old generation [{}], expected generation [{}], discarding",
            timerMsg.key(), timerMsg.generation(), timer.generation());
    return Optional.empty();
}
```

只要消息来自已移除的 key、旧重启实例（`owner != this`），或是被覆盖的旧代际，都会静默丢弃。单次定时器在放行瞬间顺便移出 `timers` map，避免内存残留。

### 2. `StashSupport`：为什么必须配双端邮箱？

继承 [AbstractActorWithStash.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/AbstractActorWithStash.java) 的 Actor 声明了 `RequiresMessageQueue<DequeBasedMessageQueueSemantics>`，核心逻辑都在 [StashSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/StashSupport.java)：

- 构造时检查 `cell.mailbox().messageQueue()` 是否实现 `DequeBasedMessageQueueSemantics`，否则立即抛出 `ActorInitializationException`。
- `stash()` 从 `cell.currentMessage()` 取出当前信封 `Envelope` 追加到内部 `ArrayList<Envelope> theStash`：同一个信封引用不能连续 `stash()` 两次；超过配置的 `stashCapacity` 会抛出 `StashOverflowException`。
- `unstashAll()` **从后往前遍历** `theStash`，调用 `mailbox.enqueueFirst(self, envelope)` 逐个塞回邮箱队首——这样先被 `stash` 的消息最终依然排在最前面，严格保序！同时如果某条暂存消息是 `Terminated`，还会补调 `cell.terminatedQueuedFor(...)` 维持 DeathWatch 内部状态一致性。

---

## 五、`AbstractFSM`、`BackoffSupervisor` 与 `CircuitBreaker`

### 1. `AbstractFSM`：状态函数、转换钩子与内建超时

[AbstractFSM.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/AbstractFSM.java) 把常见的"枚举状态 + `become`"模式标准化了：

- 通过 `startWith`、`when(state, stateTimeout, builder)`、`whenUnhandled`、`onTransition`、`onTermination` 声明状态机，构造末尾必须调用 `initialize()` 激活初始状态和初始超时。
- `createReceive()` 拦截两类内部消息：`TimeoutMarker(generation)` 用于实现状态超时（任何普通消息或命名定时器到达时都会 `cancelTimeout()` 并递增 `timeoutGeneration`，因此旧超时自动失效）；`NamedTimerMsg` 同样采用 `owner == this && active.generation == timerMsg.generation()` 的双令牌校验（与 `TimerSchedulerImpl` 不同的是，FSM 命名定时器的 `sender` 为 `getSelf()`）。
- 外部 Actor 可发送 `SubscribeTransitionCallBack` 订阅状态迁移；FSM 会通过 `watchWith` 监听订阅者并在它终止时自动清理，但若此前已在直接 `watch` 它，则会发出一条 `Warning` 提示需要手动退订。

### 2. `BackoffSupervisor`：把"立即重启"改成"先停后退避再建"

普通监督策略里的 `Restart` 会立刻同步重启子 Actor，下游数据库一旦抖动就会引发重启风暴。Tapio 在 `pattern/internal` 拆出了公共基类 [AbstractBackoffSupervisor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/internal/AbstractBackoffSupervisor.java) 与两个子类：

- [BackoffOnRestartSupervisor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/internal/BackoffOnRestartSupervisor.java)：拦截子 Actor 的 `Restart` 决定，但它做了一个极巧妙的偷梁换柱——**并没有直接返回 `Restart`，而是先 `become(waitChildTerminatedBeforeBackoff(childRef).orElse(handleBackoff()))`，然后返回 `SupervisorStrategy.Directive.Stop`！** 等子 Actor 彻底停掉并收到 `Terminated` 后，再将 `child = null`，调用 `RetrySupport.calculateDelay(...)` 算出指数退避时长，调度一条 `BackoffSupervisor.StartChild.INSTANCE` 给自己，并递增 `restartCount`。若子 Actor 是自行停止而非崩溃重启，父级直接跟着 `stop(getSelf())`。
- [BackoffOnStopSupervisor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/internal/BackoffOnStopSupervisor.java)：监听子 Actor 正常或异常停止引发的 `Terminated`；只要尚未收到匹配 `finalStopMessage` 的消息且未超过 `maxNrOfRetries`，就同样调度指数退避重建。

子 Actor 停止期间发往监督者的消息不会丢弃，而是按 `HandlingWhileStopped`（转发到 `deadLetters`、转发给替补 Actor `ForwardTo`，或直接 `ReplyWith` 指定降级回复）处理；重连稳定后，`BackoffReset.AutoReset` 会调度 `ResetRestartCount(restartCount)`（同样带当前计数锚点校验，防止误清）归零退避计数。

### 3. `CircuitBreaker`：三个单例状态对象撑起的无锁熔断器

[CircuitBreaker.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/CircuitBreaker.java) 没有用任何 `synchronized` 锁，核心技巧是**把三种状态做成了内部单例对象**，并让它们直接继承并发原语：

```mermaid
stateDiagram-v2
    [*] --> ClosedState : "构造时 _enter() 计数归零"
    ClosedState --> OpenState : "callFails() 使 AtomicInteger == maxFailures"
    OpenState --> HalfOpenState : "resetTimeout 到期调度 attemptReset()"
    HalfOpenState --> ClosedState : "唯一试探调用 callSucceeds()"
    HalfOpenState --> OpenState : "唯一试探调用 callFails()，按退避因子拉长下次等待"
    OpenState --> OpenState : "快速失败抛出 CircuitBreakerOpenException"
    HalfOpenState --> HalfOpenState : "其余并发请求 tryAcquire() 失败，快速拒绝"
```

- `ClosedState extends AtomicInteger`：失败时 `if (incrementAndGet() == maxFailures) tripBreaker(this)`，用严格 `==` 保证多线程并发失败时只有一个赢家触发跳闸；成功时 `set(0)` 清零。
- `OpenState extends AtomicLong`：字段存打开瞬间的 `System.nanoTime()`。进入 `_enter()` 时调度 `currentResetTimeout` 后触发 `attemptReset()`，并立刻按 `exponentialBackoffFactor` 和 `randomFactor` 预计算下一次的 `currentResetTimeout`（上限钳位在 `maxResetTimeout`，回到 `ClosedState._enter()` 时恢复为初始 `resetTimeout`）。
- `HalfOpenState extends AtomicBoolean`：进入时置为 `true`；并发请求调用 `tryAcquire()`（`compareAndSet(true, false)`），**只有一个试探请求能放行**，其余立刻以 `CircuitBreakerOpenException(Duration.ZERO)` 快速失败。

`callWithCircuitBreaker` 同样支持自定义 `BiFunction<T, Throwable, Boolean> defineFailure`，让你决定哪些业务返回值算失败、哪些异常忽略不计入熔断。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [LightArrayRevolverScheduler.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LightArrayRevolverScheduler.java) | `actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala` | 使用 `VarHandle` 替代 `Unsafe`；`TaskHolder` 与 `Timer` 语义、位掩码、`TaskRunOnClose` 保持对齐 |
| [Scheduler.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Scheduler.java) | `actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala` | 统一纯 Java API，参数直接使用 `java.time.Duration` 与 `Executor` |
| [Patterns.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/Patterns.java) | `actor/src/main/scala/org/apache/pekko/pattern/Patterns.scala` | 返回 `CompletionStage<Object>`；移除了 Scala DSL 与 Future 重载 |
| [AskableActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/AskableActorRef.java) | `actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala` | 拆分独立类保留 `internalAsk` 分派、终止目标投递与异常消息文本 |
| [PromiseActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/PromiseActorRef.java) | `actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala` | 配合 [AbstractPromiseActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/AbstractPromiseActorRef.java) 的 `VarHandle` 与 Java 25 模式匹配 `switch` 实现无锁状态机 |
| [PipeToSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/PipeToSupport.java) | `actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala` | 当前 `to(...)` 直接调用 `future.whenComplete(...)`，保存的 `executor` 字段暂未用于 `whenCompleteAsync` |
| [GracefulStopSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/GracefulStopSupport.java) | `actor/src/main/scala/org/apache/pekko/pattern/GracefulStopSupport.scala` | 复用 `PromiseActorRef` + `Watch`/`Unwatch` 完成异步终止等待 |
| [RetrySupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/RetrySupport.java) | `actor/src/main/scala/org/apache/pekko/pattern/RetrySupport.scala` | 额外在 `handleAsync` 中先解包 `CompletionException` 再做 `NonFatal` 判断 |
| [ActorSelection.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSelection.java) | `actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala` | `Glob.matches` 独立为纯 Java 无递归双指针匹配工具 |
| [TimerSchedulerImpl.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/TimerSchedulerImpl.java) | `actor/src/main/scala/org/apache/pekko/actor/Timers.scala` | 使用 `sealed interface TimerMode` 与 `record` 封装内部消息，`sender` 对齐为 `ActorRef.noSender` |
| [StashSupport.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/StashSupport.java) | `actor/src/main/scala/org/apache/pekko/actor/Stash.scala` | 与 `AbstractActorWithStash` 组合，强制校验 `DequeBasedMessageQueueSemantics` |
| [AbstractFSM.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/AbstractFSM.java) | `actor/src/main/scala/org/apache/pekko/actor/AbstractFSM.scala` | 合并 Java 友好构建器，命名定时器与 `TimeoutMarker` 使用代际/实例令牌防护 |
| [AbstractBackoffSupervisor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/internal/AbstractBackoffSupervisor.java) | `actor/src/main/scala/org/apache/pekko/pattern/HandleBackoff.scala` | 合并公共退避逻辑，使用 Java 25 `switch` 匹配 `HandlingWhileStopped` |
| [BackoffOnRestartSupervisor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/internal/BackoffOnRestartSupervisor.java) | `actor/src/main/scala/org/apache/pekko/pattern/internal/BackoffOnRestartSupervisor.scala` | 拦截 `Restart` 改返回 `Stop` + 等待 `Terminated` 后按退避调度重建 |
| [BackoffOnStopSupervisor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/internal/BackoffOnStopSupervisor.java) | `actor/src/main/scala/org/apache/pekko/pattern/internal/BackoffOnStopSupervisor.scala` | 对齐 `finalStopMessage` 与 `maxNrOfRetries` 判断逻辑 |
| [CircuitBreaker.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/pattern/CircuitBreaker.java) | `actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala` | 使用 `sealed interface State` 与单例内部状态类，`stage == null` 放入 `try` 内，防溢出比较 `maxResetTimeout` |

---

## 读完源码的实战直觉与避坑指南

1. **永远优先用 `Timers` 而不是裸调 `Scheduler`**：裸调 `scheduler.scheduleOnce` 在 Actor 内部cancel后无法拦截已经进入邮箱的在途消息，也不感知 Actor 重启。`TimerSchedulerImpl` 的 `owner + generation` 双令牌几乎零开销，却能帮你省下极难复现的幽灵定时 bug。
2. **用 `ask` 一定要想清楚超时和死信**：`PromiseActorRef` 是按请求创建的，如果目标 Actor 不回包，它会在时间轮里活满整个 `timeout` 才触发清理；若业务侧忘记处理超时或设置了超长超时（比如几分钟），等于把临时引用长期留在内存里。而在 Actor 内部需要等待外部异步结果时，优先用 `pipe(...).to(getSelf())` 而不是在回调里直接读写 Actor 字段。
3. **带 `Stash` 务必配容量上限**：`StashSupport` 内部就是个 `ArrayList<Envelope>`，如果配置 `stashCapacity <= 0`（无界）而状态转换永远卡住，它就是静默的 OOM 炸弹；配置合理的上限能让异常通过 `StashOverflowException` 尽早暴露给监督者。
4. **注意 `BackoffOnRestartSupervisor` 会把 `Restart` 转成 `Stop`**：这意味着在子 Actor 眼里，每次退避重建走的都是完整 `postStop` → 新建实例 → `preStart`（而不是 `preRestart` → `postRestart`），同时 `ActorSelection` 在退避窗口内可能短暂找不到该子节点，依赖它的调用方需要结合 `HandlingWhileStopped` 策略设计降级语义。

---

下一篇我们把视角从"单个 Actor 怎么工作"拉升到整个 `ActorSystem` 的观测与收尾：事件总线 `EventStream` 如何靠写时锁索引、读时不可变快照跑出高吞吐？日志系统如何在启动和关闭的生死瞬间保证零丢日志？以及 `ActorSystem.terminate()` 背后那张精密的 `CoordinatedShutdown` DAG 是怎么运转的。

[返回总目录](README.md) | [上一篇：04 · Let It Crash 的真相](04-supervision-fault-handling-and-deathwatch.md) | [下一篇：06 · 可观测与优雅退场](06-eventstream-logging-and-coordinated-shutdown.md)
