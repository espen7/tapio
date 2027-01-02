[返回总目录](README.md) | [上一篇：01 · 从 ActorSystem.create 开始](01-actorsystem-and-actor-tree.md) | [下一篇：03 · Dispatcher 调度引擎](03-dispatcher-and-virtual-threads.md)

# 02 · 一条消息的奇幻漂流：tell、Mailbox 位状态机与 BatchingExecutor

上一篇里，我们拿到了一个活生生的 `ActorRef`。接下来是 Actor 模型最核心、也最容易被神话的一幕：当你写下 `ref.tell(msg, sender)` 时，并没有魔法线程为你一对一服务——消息只是被装进信封、塞进队列，然后在一场精密的 CAS 状态机接力中，保证**同一个 Actor 同一时刻绝不会被两个线程同时执行**。

这篇专栏带你把这条消息从 `tell` 到 `receive` 的每一跳拆到字节级。

## 带着问题读源码

1. **没有 `synchronized` 锁，Mailbox 凭什么保证 Actor 的单线程语义？** 如果线程 A 刚处理完最后一条消息准备收工，线程 B 恰好投递了新消息，怎么防止这条新消息永远没人来消费（lost wakeup）？
2. **系统消息（如 `Terminate`、`Suspend`、`Failed`）为什么不会饿死在普通消息洪峰后面？** 它们为什么还要自己搞一条侵入式无锁链表，而不是复用 `ConcurrentLinkedQueue`？
3. **Actor A 给 Actor B 发消息、B 又立刻给 C 发消息，真的每次都要经过线程池排队吗？** `BatchingExecutor` 是怎么在当前线程“顺手合批”的？如果中间遇到阻塞或异常又怎么办？

---

## 一、`tell` 的完整接力链路：五跳抵达 `receive`

在 Tapio 中，一条普通消息从发送方走进目标 Actor 的 `receive`，严格经过五跳：

```mermaid
sequenceDiagram
    participant Caller as 调用线程
    participant Ref as LocalActorRef
    participant Cell as ActorCell (Dispatch)
    participant Disp as Dispatcher
    participant Mbox as Mailbox
    participant Exec as ExecutorService

    Caller->>Ref: tell(message, sender)
    Ref->>Cell: sendMessage(message, sender)
    Cell->>Cell: Envelope.apply(msg, sender, system)
    Cell->>Disp: dispatch(cell, envelope)
    Disp->>Mbox: enqueue(self, envelope)
    Disp->>Disp: registerForExecution(mbox, true, false)
    Disp->>Mbox: canBeScheduledForExecution && setAsScheduled()
    Disp->>Exec: executorService().execute(mbox)
    Exec-->>Mbox: run()
    Mbox->>Mbox: processAllSystemMessages()
    Mbox->>Mbox: processMailbox() → actor.invoke(next)
    Mbox->>Mbox: finally: setAsIdle()
    Mbox->>Disp: registerForExecution(this, false, false)
```

每一步都有明确的边界：
- **信封封装**：[Envelope.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Envelope.java) 是一个不可变 `record Envelope(Object message, ActorRef sender)`。`Envelope.apply(...)` 会拦截 `null` 消息（直接抛 `InvalidMessageException`），并把 `null` sender 规范化为 `system.deadLetters()`。
- **异常处理边界**：[Dispatch.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/Dispatch.java) 的 `sendMessage` 包裹了 `dispatcher().dispatch(...)`。如果入队过程抛了 `InterruptedException`（例如有界邮箱被中断），会发布错误并恢复中断标志；如果是非致命异常，会通过 `DispatchFailureReporting.report` 吞掉并记录（防止 EventStream 递归重入自身导致栈溢出）。
- **调度解耦**：[Dispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Dispatcher.java) 从不直接调用 Actor！它只做两件事：`mbox.enqueue(...)` 把信投进去，再 `registerForExecution(mbox, true, false)` 尝试把 `Mailbox` 这个 `Runnable` 提交到线程池。

> [!TIP]
> 注意 `Mailbox.run()` 的 `finally` 块：**先 `setAsIdle()` 清除 `Scheduled` 位，再调用 `dispatcher().registerForExecution(this, false, false)`**。这一对动作加上生产者侧的“先入队、再 `setAsScheduled()`”，构成了经典的双重检查握手，彻底消灭了 lost wakeup：哪怕新消息恰在 `processMailbox()` 退出之后、`setAsIdle()` 之前到达，生产者即使抢 `Scheduled` 失败，消费者在 `setAsIdle()` 之后重新注册时也一定能看见这条新消息！

---

## 二、`Mailbox` 位掩码状态机：把四种语义塞进一个 `int`

[Mailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Mailbox.java) 配合 [AbstractMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/AbstractMailbox.java)（持有 `mailboxStatusHandle` 和 `systemMessageHandle` 两个 `VarHandle`），仅用一个 `volatile int _statusDoNotCallMeDirectly` 就原子地表达了关闭、调度、挂起计数三件大事。

### 2.1 位布局一览

```java
// Mailbox.java
public static final int Open = 0;               // 0000...0000
public static final int Closed = 1;             // 0000...0001
public static final int Scheduled = 2;          // 0000...0010
public static final int shouldScheduleMask = 3; // 0000...0011 (低2位)
public static final int shouldNotProcessMask = ~2; // 除 Scheduled 外任意位为 1 都不可处理普通消息
public static final int suspendMask = ~3;       // 高 30 位非零即挂起
public static final int suspendUnit = 4;        // 0000...0100 (每次 suspend 加 4)
```

把位图画出来，设计之美一目了然：
- **bit 0**：`Closed`（一旦置为 `1`，`becomeClosed()` 就把它钉死在 `Closed`，后续 `resume()` / `suspend()` 都直接保持 `Closed` 并返回 `false`）
- **bit 1**：`Scheduled`（保证同一个 Mailbox 同一时刻最多只有一个 task 在执行队列中）
- **bit 2 ~ bit 31**：**嵌套挂起计数器**！每次 `suspend()` 原子加 `4`（`suspendUnit`），每次 `resume()` 原子减 `4`（不会减成负数）。

这套位布局让所有核心判断都退化成一条位运算：
- **能否处理普通消息？** `(currentStatus() & shouldNotProcessMask) == 0` —— 既未 `Closed` 且挂起计数为 `0`（不管 `Scheduled` 位是 0 还是 1）。
- **能否抢占调度权？** `(old & shouldScheduleMask) == Open` —— 只有未 `Closed` 且未 `Scheduled` 时才能 CAS 置入 `Scheduled`。哪怕挂起计数 > 0（Actor 处于 suspended 状态），只要还没 `Closed` 且未 `Scheduled`，依然**可以被调度去消费系统消息**（否则谁来处理唤醒它的 `Resume` 或 `Terminate`？）！
- **`canBeScheduledForExecution`**：当 `current == Open || current == Scheduled` 时，普通消息提示或系统消息提示任一为真即可；当 `current == Closed` 时恒返回 `false`；当处于挂起态时，**只看 `hasSystemMessageHint || hasSystemMessages()`**。

```mermaid
stateDiagram-v2
    [*] --> Open: 创建 (status = 0)
    Open --> Scheduled: setAsScheduled() [status |= 2]
    Scheduled --> Open: setAsIdle() [status &= ~2]
    Open --> Suspended: suspend() [status += 4]
    Scheduled --> SuspendedScheduled: suspend() [status += 4]
    Suspended --> Open: resume() 归零 [status -= 4]
    Suspended --> SuspendedScheduled: setAsScheduled() [仍可调度系统消息]
    SuspendedScheduled --> Suspended: setAsIdle()
    Open --> Closed: becomeClosed() [status = 1]
    Scheduled --> Closed: becomeClosed() [status = 1]
    Suspended --> Closed: becomeClosed() [status = 1]
    SuspendedScheduled --> Closed: becomeClosed() [status = 1]
    Closed --> [*]
```

---

## 三、`DefaultSystemMessageQueue`：侵入式无锁单链表

系统消息（`Create`、`Supervise`、`Failed`、`Suspend`、`Resume`、`Recreate`、`Terminate`、`Watch`、`Unwatch`、`DeathWatchNotification`）决定了 Actor 的生死与监督树一致性，因此必须满足两个苛刻条件：**无界（永不因队列满丢消息）** 与 **高优先级（压过所有普通消息）**。

[SystemMessageQueue.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/SystemMessageQueue.java) 和 [DefaultSystemMessageQueue.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/DefaultSystemMessageQueue.java) 给出了极致的答案——直接把链表指针 `next` 侵入式地挂在每个 `SystemMessage` 对象上，做到入队**零额外 Node 分配**：

```java
// DefaultSystemMessageQueue.java
@InternalStableApi
@Override
public final void systemEnqueue(ActorRef receiver, SystemMessage message) {
    for (;;) {
        assert message.unlinked();
        SystemMessage current = systemQueueGet();
        if (current == NoMessage.INSTANCE) {
            if (actor() != null) dispatcher().mailboxes.deadLetterMailbox().systemEnqueue(receiver, message);
            return;
        }
        message.next(current);
        if (systemQueuePut(current, message)) return;
        message.unlink();
    }
}
```

三个细节值得反复玩味：
1. **CAS 头插，O(1) 零分配**：新消息的 `next` 指向当前表头 `current`，然后 CAS 替换 `_systemQueueDoNotCallMeDirectly`。如果竞争失败，先 `message.unlink()` 再重试（严守 `assert message.unlinked()` 不变量，防止同一条消息被挂进两条链）。
2. **摘取时原地反转**：因为头插是 LIFO，所以 `systemDrain(newContents)` 用一次 CAS 把整条链摘下来，然后原地反转链表为 FIFO 再逐条投递给 `actor.systemInvoke(message)`。
3. **`NoMessage.INSTANCE` 哨兵封口**：在 `Mailbox.cleanUp()` 关闭邮箱时，会调用 `systemDrain(NoMessage.INSTANCE)`。这个哨兵一旦写入表头，后续任何迟到的 `systemEnqueue` 看到 `current == NoMessage.INSTANCE` 都会直接改道投递到 `deadLetterMailbox()`，彻底切断关闭后的消息漏网。

### 3.1 `throughput`、`throughput-deadline-time` 与中断传播

看看 `Mailbox.processMailbox()` 和 `processAllSystemMessages()` 是如何防止单个高频 Actor 霸占线程的：
- `processMailbox()` 每次最多连续处理 `Math.max(dispatcher().throughput(), 1)` 条普通消息。
- 如果配置了 `throughput-deadline-time`，会用 `System.nanoTime()` 计算截止时间（`deadlineNs`），**每处理完一条普通消息、并顺手排空一次系统消息后**，检查 `System.nanoTime() - deadlineNs >= 0` 即主动让出线程！
- **中断传播极度严谨**：
  - 在 `processMailbox()` 里，若处理完一条普通消息后检测到 `Thread.interrupted()`，立即通过 `ActorCell.throwUnchecked` 抛出 `InterruptedException("Interrupted while processing actor messages")` 跳出批次。
  - 在 `processAllSystemMessages()` 里，如果处理某条系统消息时被中断，它不会中途放弃剩下已摘出的系统消息，而是把 `interruption` 暂存下来，等**本批系统消息全部处理完**（以及若邮箱已关闭则全部转投 deadLetters 后），再清理中断标志并重抛 `interruption`。

> [!NOTE]
> `Mailbox.hasMessages()` 和 `numberOfMessages()` 只查询普通队列 `messageQueue`，不包含系统消息。需要判断系统消息时必须单独调用 `hasSystemMessages()`。

---

## 四、`BatchingExecutor`：嵌套提交的“顺风车”优化

打开 [BatchingExecutor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/BatchingExecutor.java)，它是 `AbstractMessageDispatcher` 的父类（Java 单继承约束下将上游 mixin 合并为继承关系）。

它的核心思想非常简单：**当线程已经正在运行一个 `Batchable` 任务（比如 `TaskInvocation`）时，如果它又提交了另一个 `Batchable` 任务，不要立刻丢回线程池队列增加调度与缓存抖动，而是直接塞进当前线程私有的 `ArrayDeque<Runnable>` 批次里顺手跑掉！**

```java
@Override
public void execute(Runnable runnable) {
    if (batchable(runnable)) {
        AbstractBatch batch = _tasksLocal.get();
        if (batch == null) {
            AbstractBatch newBatch = resubmitOnBlock() ? new BlockableBatch() : new Batch();
            newBatch.add(runnable);
            unbatchedExecute(newBatch);
        } else {
            batch.add(runnable);
        }
    } else {
        unbatchedExecute(runnable);
    }
}
```

这里有两个容易踩坑的工程保护：
- **异常重投（`resubmitUnbatched`）**：如果批次中某个任务抛出异常，`catch (Throwable t)` 会先摘除 `_tasksLocal`，如果队列里还有没来得及跑的剩余任务，调用 `unbatchedExecute(this)` 把整个剩余批次重新提交回底层 Executor，然后再把原异常向上抛出——绝不会因为一个任务炸了连累同批次的其他任务蒸发！
- **阻塞上下文联动（`BlockableBatch` + [BlockContext.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/BlockContext.java)）**：当 `resubmitOnBlock()` 为 `true` 时，批处理会包装成 `BlockableBatch` 并通过 `BlockContext.withBlockContext(this, ...)` 挂到当前线程。一旦用户代码通过 `BlockContext.blockOn(...)` 执行阻塞操作，框架会**立刻先把队列里剩余的未执行任务 `resubmitUnbatched()` 交回线程池让别的线程去跑**，自己再安心阻塞！
- **虚拟线程关闭合批**：在 [Dispatcher.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Dispatcher.java) 中，`batchable(runnable)` 会先检查 `if (isVirtualized) return false;`。在虚拟线程模型下，每个任务都很轻且不需要线程复用合批，关闭合批反而能避免多个 Actor 互相拖累调度延迟。

---

## 五、`Mailboxes.getMailboxType`：五层选型与家族数据结构对比

[Mailboxes.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Mailboxes.java) 的 `getMailboxType(props, dispatcherConfig)` 严格按五层优先级决定一个 Actor 最终获得什么邮箱：

```mermaid
flowchart TD
    S1["1. deploy.mailbox 非空\n(Deployer 或 Props.withMailbox)"] -->|"命中"| V["verifyRequirements()\n校验 Produces vs Requires"]
    S1 -->|"未命中"| S2["2. dispatcher 非默认且非 ..\n且 dispatcherConfig 含 mailbox-type"]
    S2 -->|"命中"| V
    S2 -->|"未命中"| S3["3. Actor 实现 RequiresMessageQueue<T>\n按 mailbox.requirements 映射查找"]
    S3 -->|"命中或回退 mailbox-requirement"| V
    S3 -->|"未命中"| S4["4. dispatcherConfig 含 mailbox-requirement\n(非空字符串)"]
    S4 -->|"命中"| V
    S4 -->|"未命中"| S5["5. default-mailbox\n(默认 UnboundedMailbox)"]
    S5 --> V
```

每次命中后都要经过 `verifyRequirements` 双重校验：如果邮箱声明了 `ProducesMessageQueue<P>`，则 `P` 必须同时满足 Dispatcher 的 `mailbox-requirement` 和 Actor 的 `RequiresMessageQueue<R>`。

### 5.1 内置邮箱数据结构横向对比

| 邮箱类型 | 底层队列实现 | 是否有界 / 阻塞 | 核心特性与源码细节 |
| --- | --- | --- | --- |
| [UnboundedMailbox](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedMailbox.java) | `ConcurrentLinkedQueue<Envelope>` | 无界 / 非阻塞 | 默认邮箱；`LoggerMailbox` 也继承其 `MessageQueue` |
| [BoundedMailbox](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/BoundedMailbox.java) | `LinkedBlockingQueue<Envelope>` | 有界 / 可超时阻塞 | `pushTimeOut >= 0` 用 `offer(timeout)` 失败转 deadLetter；`< 0` 用 `put()` 无限等待；非零超时触发一次性警告；中断原样泛型重抛 |
| [UnboundedDequeBasedMailbox](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedDequeBasedMailbox.java) | `LinkedBlockingDeque<Envelope>` | 无界 / 双端 | 支撑 `Stash` 的 `enqueueFirst`（插回队头） |
| [UnboundedPriorityMailbox](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedPriorityMailbox.java) | `PriorityBlockingQueue<Envelope>` | 无界 / 堆排序 | 默认初始容量 11；**不保证**同优先级 FIFO |
| [UnboundedStablePriorityMailbox](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedStablePriorityMailbox.java) | `StablePriorityBlockingQueue<Envelope>` | 无界 / 稳定堆 | 继承 `PriorityQueueStabilizer`，用 `AtomicLong seqNum` 为每个元素打递增序号，同优先级严格 FIFO |
| [UnboundedControlAwareMailbox](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedControlAwareMailbox.java) | 双 `ConcurrentLinkedQueue` | 无界 / 双队列 | `ControlMessage` 入 `controlQueue`；`dequeue()` 总是先 `controlQueue.poll()` 再 `queue.poll()` |
| [SingleConsumerOnlyUnboundedMailbox](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/SingleConsumerOnlyUnboundedMailbox.java) | `NodeMessageQueue`（继承 [AbstractNodeQueue](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/AbstractNodeQueue.java)） | 无界 / MPSC | 经典 Vyukov 无锁链表：`add` 只需一次 `getAndSet` + `setRelease`；`pollNode` 用 acquire/release 读取并在生产者断链窗口内 `Thread.onSpinWait()`；`count()` 为 O(n) 遍历 |
| `DeadLetterMailbox`（位于 [Mailboxes.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Mailboxes.java)） | 无存储直转 | 恒封闭（`becomeClosed()`） | 全系统唯一单例；普通消息若还不是 `DeadLetter` 则包装转发到 `deadLetters`（防无限递归）；系统消息也转为 `DeadLetter` 发出 |

> [!WARNING]
> 使用 `BoundedMailbox` 且配置 `mailbox-push-timeout-time > 0`（或负值）时，请务必清醒地认识到：**`tell` 会从“异步无阻塞”退化为“可能阻塞发送方线程甚至引发死锁”**。`Mailboxes.warnOnNonZeroPushTimeout` 之所以会专门打印一条 Warning，正是为了提醒你优先把超时设为 `0`。

---

## 六、收尾防线：`TaskInvocation`、`DispatchFailureReporting` 与邮箱关闭排空

在结束消息投递主线之前，还有两个极容易被忽略、却决定了故障时系统会不会“雪上加霜”的精妙细节。

### 6.1 `DispatchFailureReporting`：切断日志重入死循环

想象一个灾难场景：`Dispatcher` 或 `TaskInvocation` 在投递/执行任务时出错，于是向 `EventStream` 发布一条 `Error` 日志；而 `EventStream` 里的默认 Logger 本身是一个 Actor，发布日志等于再次向 `Dispatcher` 投递消息——如果此时 `Dispatcher` 已经损坏或拒绝执行，它又会发布一条 `Error` 日志，瞬间形成无限递归 `StackOverflowError`！

[DispatchFailureReporting.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/DispatchFailureReporting.java) 用一个极轻量的线程集合 `REPORTING = ConcurrentHashMap.newKeySet()` 干净地切断了这条环路：

```java
public static void report(EventStream eventStream, LogEvent event) {
    Thread thread = Thread.currentThread();
    if (!REPORTING.add(thread)) {
        StandardOutLogger.INSTANCE.tell(event, io.github.espen7.tapio.actor.ActorRef.noSender);
        return;
    }
    try {
        eventStream.publish(event);
    } finally {
        REPORTING.remove(thread);
    }
}
```

只要当前线程已经在“上报故障”途中（`REPORTING.add(thread)` 返回 `false`），它就不再走异步 `EventStream`，而是**同步直调 `StandardOutLogger.INSTANCE.tell(...)`** 把日志刷到标准输出！

### 6.2 `TaskInvocation` 与 `Mailbox.cleanUp()`

- **[TaskInvocation.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/TaskInvocation.java)**：实现了 `Batchable` 并委托 `ScalaBatchable.isBatchable(runnable)` 判断内部任务是否可合批。它的 `catch` 块只吞掉非致命异常并转为 `Error(error, "TaskInvocation", TaskInvocation.class, String.valueOf(error.getMessage()))`——注意 `String.valueOf(...)`，因为 Tapio 的 `LogEvent` 要求 `message` 非 `null`；最后在 `finally` 里必定执行 `cleanup.run()` 释放 `Dispatcher` 的 `inhabitants` 计数。
- **`Mailbox.cleanUp()`**：在 Actor 注销关闭邮箱时调用（详见 [Mailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Mailbox.java)）：
  1. 先调用 `systemDrain(NoMessage.INSTANCE)`——既摘出所有尚未处理的系统消息，又用 `NoMessage.INSTANCE` 哨兵**原子封死表头**。
  2. 把摘出的系统消息逐条 `unlink()` 后转交给 `deadLetterMailbox().systemEnqueue(actor.self(), message)`。
  3. 再调用普通队列的 `messageQueue.cleanUp(actor.self(), dlm.messageQueue())`，把剩余普通消息全部倾倒进死信队列。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [AbstractMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/AbstractMailbox.java) / [Mailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Mailbox.java) | `dispatch/AbstractMailbox.java`、`dispatch/Mailbox.scala` | 用 `VarHandle`（`MethodHandles.privateLookupIn`）取代上游 `Unsafe`/field updater；位布局（`Open=0`/`Closed=1`/`Scheduled=2`/`suspendUnit=4`）与 `processMailbox` 逻辑完全一致。 |
| [DefaultSystemMessageQueue.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/DefaultSystemMessageQueue.java) / [SystemMessageQueue.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/SystemMessageQueue.java) | `dispatch/Mailbox.scala`（`DefaultSystemMessageQueue`） | 拆为独立 Java 抽象类承载上游 mixin；以 `SystemMessage.next` 直接表达擦除后的链头。 |
| [BatchingExecutor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/BatchingExecutor.java) / [BlockContext.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/BlockContext.java) | `dispatch/BatchingExecutor.scala`、`scala.concurrent.BlockContext` | Java 无 Scala `Batchable`，`ScalaBatchable` 仅识别 Tapio `Batchable`；`BlockContext` 自建线程私有栈实现等价 `blockOn` 重投。 |
| [Mailboxes.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/Mailboxes.java) | `dispatch/Mailboxes.scala` | 内置全系统唯一 `deadLetterMailbox`；保留五层选型、`bounded-capacity:N` 与 `stashCapacity` 不可变快照缓存。 |
| [UnboundedMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedMailbox.java) / [BoundedMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/BoundedMailbox.java) | `dispatch/Mailbox.scala` | `BoundedMailbox.MessageQueue.enqueue` 通过泛型重抛保持 `InterruptedException` 原样传播；`UnboundedMailbox.MessageQueue` 非 final 以容纳 `LoggerMailbox`。 |
| [UnboundedDequeBasedMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedDequeBasedMailbox.java) / [UnboundedControlAwareMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedControlAwareMailbox.java) | `dispatch/Mailbox.scala` | 底层分别对齐 `LinkedBlockingDeque` 与双 `ConcurrentLinkedQueue`。 |
| [UnboundedPriorityMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedPriorityMailbox.java) / [UnboundedStablePriorityMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/UnboundedStablePriorityMailbox.java) | `dispatch/Mailbox.scala`、`util/StablePriorityBlockingQueue.scala` | 稳定排序拆出 `PriorityQueueStabilizer` + `StablePriorityBlockingQueue`。 |
| [SingleConsumerOnlyUnboundedMailbox.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/SingleConsumerOnlyUnboundedMailbox.java) / [AbstractNodeQueue.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/AbstractNodeQueue.java) | `dispatch/AbstractNodeQueue.java`、`dispatch/Mailbox.scala` | 将 `AbstractNodeQueue` 改为 `VarHandle` acquire/release 语义，保留节点复用（`pollNode` → `addNode`）。 |

## 读完源码的实战直觉与避坑指南

1. **公平性与吞吐量权衡靠 `throughput` 和 `throughput-deadline-time`**：默认的 `throughput` 让单个热点 Actor 一次连跑多条消息以提升 CPU 缓存命中率，但如果单条消息耗时数百毫秒，就会把同线程池里的其他 Actor 饿死。此时应同时下调 `throughput` 并设置合理的 `throughput-deadline-time`。
2. **需要“紧急消息插队”时，优先用 `UnboundedControlAwareMailbox` 而不是自己搞优先级堆**：双 `ConcurrentLinkedQueue` 是无锁 O(1) 的，而 `PriorityBlockingQueue` 内部使用全局 `ReentrantLock` + 二叉堆调整，高并发下锁竞争明显高于双队列。
3. **只有确信消费端只有一个（标准 Actor）且想压榨极低分配率时，才选 `SingleConsumerOnlyUnboundedMailbox`**：但注意它的 `numberOfMessages()`（`count()`）是 O(n) 遍历链表，**别在高频热路径或监控探针里频繁调用**；同时它的 `pollNode` 在极短的生产者断链窗口内会 `Thread.onSpinWait()`。
4. **永远不要假设 `DeadLetterMailbox` 会帮你缓冲消息**：它甚至没有真正的存储队列，Actor 注销切入 `DeadLetterMailbox` 后，每一条滞留或迟到的普通消息都会立刻转为 `DeadLetter` 发往 `deadLetters`。

---

上一篇看到的是消息进出了 `Mailbox`，这一篇里 `Dispatcher` 只是露了半张脸。下一篇我们把镜头彻底推向调度引擎：`Dispatcher` 怎么在没有 Actor 时优雅地“自我关闭”并在有新 Actor 时起死回生？`ForkJoinPool`、`ThreadPoolExecutor`、`PinnedDispatcher` 以及 Java 25 虚拟线程又是如何装配到同一套引擎里的？

[返回总目录](README.md) | [上一篇：01 · 从 ActorSystem.create 开始](01-actorsystem-and-actor-tree.md) | [下一篇：03 · Dispatcher 调度引擎](03-dispatcher-and-virtual-threads.md)
