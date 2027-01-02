[返回总目录](README.md) | [上一篇：03 · Dispatcher 调度引擎](03-dispatcher-and-virtual-threads.md) | [下一篇：05 · 时间轮、模式与工具箱](05-scheduler-patterns-and-actor-utilities.md)

# 04 · Let It Crash 的真相：Supervision、故障状态机与 DeathWatch

“Let It Crash”是 Actor 模型最响亮的口号，但听起来越潇洒的哲学，底层状态机往往越冷酷缜密。当一个 Actor 在 `receive` 里抛出 `RuntimeException` 的那一刻，框架绝不是简单地 `catch` 一下重新 `new` 一个对象——它要瞬间冻结自己和所有子孙、防止同一批里的后续消息破坏现场、把异常精确带给父节点裁决、处理等待子 Actor 停止期间涌来的各种并发系统消息，还要在彻底死亡时有序通知所有 Watcher。

这一篇我们把 `ActorCell`、`dungeon/` 协议、`SupervisorStrategy` 与 `sysmsg` 彻底翻个底朝天。

## 带着问题读源码

1. **子 Actor 炸了以后，为什么它自己和兄弟节点不会在父节点裁决前继续乱跑消息？** 如果恰在重启等待子 Actor 终止的期间，又来了新的 `Failed`、`Suspend`、`Resume` 或 `Recreate`，框架怎么保证状态机不打架？
2. **如果 `postRestart` 或新实例的构造函数自己就炸了，而父节点却配置了 `Resume`，会发生什么？** `FailedFatallyRef` 在这里扮演了什么救命角色？
3. **Watcher 收到 `Terminated` 时，目标 Actor 到底死了没？** `watch`、`watchWith`、`DeathPactException` 与 `ReceiveTimeout` 的版本状态机又有哪些容易踩中的细节？

---

## 一、`ActorCell` 与 `dungeon/` 分工，以及四态不可变 `ChildrenContainer`

在 Tapio 中，上游 Scala `ActorCell` 混入的几个带状态 `dungeon/*` trait 按 Java 边界拆成了清晰的一组契约：
- [Dispatch.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/Dispatch.java)（抽象基类）：持有 `_mailboxDoNotCallMeDirectly` 与 `init` / `start` / `sendMessage` / `sendSystemMessage`
- [Children.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/Children.java) / [DeathWatch.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/DeathWatch.java) / [FaultHandling.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/FaultHandling.java) / [ReceiveTimeout.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/ReceiveTimeout.java)（接口）：状态字段和核心实现全部收口在 [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java)

其中最精妙的数据结构是 [ChildrenContainer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/ChildrenContainer.java) —— 它通过 `VarHandle` CAS 发布**四态不可变容器**，配合 `ChildNameReserved.INSTANCE` 名称预留占位：

```mermaid
stateDiagram-v2
    [*] --> EmptyChildrenContainer
    EmptyChildrenContainer --> NormalChildrenContainer: reserve(name) / add(name, stats)
    NormalChildrenContainer --> EmptyChildrenContainer: remove(最后一个 child)
    NormalChildrenContainer --> TerminatingChildrenContainer: shallDie(actor) [UserRequest]
    TerminatingChildrenContainer --> TerminatingChildrenContainer: withReason(Creation / Recreation / Termination)
    TerminatingChildrenContainer --> NormalChildrenContainer: remove 最后一个 toDie 且 reason != Termination
    TerminatingChildrenContainer --> TerminatedChildrenContainer: remove 最后一个 toDie 且 reason == Termination
    TerminatedChildrenContainer --> [*]
```

- **`EmptyChildrenContainer`**：共享单例 `EMPTY`，无子引用。
- **`NormalChildrenContainer`**：底层用按名称排序的 `TreeMap<String, ChildStats>` 快照。
- **`TerminatingChildrenContainer`**：多保存了 `Set<ActorRef> toDie` 与 `SuspendReason reason`：
  - `UserRequest.INSTANCE`（仅用户主动 `context.stop(child)`，`isNormal()` 仍返回 `true`）
  - `Creation()`（实现 `WaitingForChildren`）
  - `Recreation(Throwable cause)`（实现 `WaitingForChildren`）
  - `Termination.INSTANCE`（`isTerminating()` 返回 `true`，禁止再 `reserve` 新子名）
- **`TerminatedChildrenContainer`**：共享单例 `TERMINATED`，彻底封闭。

> [!TIP]
> 注意 `TerminatingChildrenContainer.isNormal()` 与 `isTerminating()` 的区分：用户主动停掉一个子 Actor（`UserRequest`）并不会把父 Actor 标记为“正在终止”，所以 `isNormal()` 依然是 `true`；只有 `reason == Termination.INSTANCE` 才是真正走向死亡。

---

## 二、异常全路径：从 `invoke` 到 `SupervisorStrategy` 裁决

当 Actor 的 `receive` 抛出异常时，整个故障链路像精密钟表一样咬合推进：

```mermaid
sequenceDiagram
    participant Mbox as Mailbox
    participant Child as Child ActorCell
    participant Parent as Parent ActorCell
    participant Strat as SupervisorStrategy

    Mbox->>Child: invoke(envelope)
    Child->>Child: 捕获 Throwable → rethrowIfFatal()
    Child->>Child: handleInvokeFailure(childrenNotToSuspend, error)
    Child->>Child: suspendNonRecursive() [挂起自身]
    Child->>Child: setFailed(self 或 failed.child)
    Child->>Child: suspendChildren(skip) [挂起子孙]
    Child->>Parent: sendSystemMessage(Failed(child, failure, uid))
    Parent->>Parent: systemInvoke(Failed) → handleFailure(failed)
    Parent->>Parent: 校验 child 存在且 child.uid() == failed.uid
    Parent->>Strat: handleFailure(context, child, cause, stats, allStats)
    alt Directive.Resume
        Strat->>Child: resume(cause)
    else Directive.Restart
        Strat->>Child: requestRestartPermission → restart(cause) / stop(child)
    else Directive.Stop
        Strat->>Child: context.stop(child)
    else Directive.Escalate
        Strat-->>Parent: 返回 false → throwUnchecked(failed.cause)
    end
```

逐段看源码里的关键防线：
1. **致命异常直接穿透**：`ActorCell.rethrowIfFatal` 只放行 `VirtualMachineError`、`ThreadDeath`、`LinkageError`；普通 `NonFatal` 和 `InterruptedException` 会进入 `handleInvokeFailure`（且中断会先被包装成 `ActorInterruptedException`，再恢复当前线程中断标志）。
2. **立即自我冻结与挂起子树**：`handleInvokeFailure` 首先判断 `!isFailed() && !childrenRefs().isTerminating()`，防止重复上报。随后立刻 `suspendNonRecursive()`（邮箱 `suspendUnit +4`，立刻停止消费新普通消息！），记录肇事者 `setFailed(...)`，并挂起除 `skip` 之外的全部子 Actor。如果连失败处理自己都抛异常了，会触发 `emergency stop`：日志报警、尝试停止所有子 Actor，并在 `finally` 里直接 `finishTerminate()`。
3. **UID 防陈旧故障**：父节点在 `handleFailure` 中先用 `childrenRefs().getByRef(failed.child)` 确认子引用仍在，再校验 `child.uid() != failed.uid`。旧 incarnation 遗留的 `Failed` 消息会被直接丢弃（打 DEBUG 日志），绝不会误伤同名重建的新子 Actor！
4. **策略四选一**：打开 [SupervisorStrategy.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/SupervisorStrategy.java)：
   - `defaultDecider`：`ActorInitializationException`、`ActorKilledException`、`DeathPactException` → **`Stop`**；普通 `Exception` → **`Restart`**；其他 `Throwable` → **`Escalate`**。
   - `stoppingStrategy`：`Exception` → **`Stop`**；其他 `Throwable` → **`Escalate`**。
   - `Escalate` 会让 `handleFailure` 返回 `false`，父节点紧接着 `ActorCell.throwUnchecked(failed.cause)` 把原异常直接抛回父节点自己的 `systemInvoke` —— 递归向上升级！
5. **`OneForOneStrategy` vs `AllForOneStrategy`**：
   - [OneForOneStrategy.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/OneForOneStrategy.java)：仅检查失败子 Actor 自身的 `stats.requestRestartPermission(...)`，通过就 `restartChild(child, cause, false)`（注意它已经自我挂起了），否则 `context.stop(child)`。
   - [AllForOneStrategy.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/AllForOneStrategy.java)：**先遍历全部兄弟检查重试许可**；只要有一个兄弟超限，就把整组全部 `stop`；全部通过时，对肇事者传 `suspendFirst = false`，对其他无辜兄弟传 `suspendFirst = true`（先 `suspend()` 再 `restart()`）。
6. **[ChildRestartStats.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ChildRestartStats.java) 的时间窗规则**：使用单调时钟 `System.nanoTime()`。当时间窗未过期时累加计数；一旦过期则重置为 `maxNrOfRetriesCount = 1` 并开启新时间窗。

> [!WARNING]
> 留意 [ChildRestartStats.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ChildRestartStats.java) 第 116 行的真实行为：当 `retries < 0`（意图“不限次数”）但同时传入了**非负时间窗** `windowMillis != null` 时，源码会执行 `retriesInWindowOkay(retries >= 0 ? retries : 1, windowMillis)`——即上限会变成每个时间窗最多 1 次！如果确实要无限重试，时间窗应传负 `Duration`（如 `Duration.ofNanos(-1)`）。

---

## 三、`systemInvoke` 三态暂存状态机与 `FailedFatallyRef`

这是 Actor 运行时里最容易让初学者看晕、但懂了之后直呼过瘾的设计。

[SystemMessage.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/sysmsg/SystemMessage.java) 是 Java 25 的 `abstract sealed class`，它的子类通过两个 marker 接口宣告自己在故障期间的暂存规则：
- **`Failed`**：同时实现 `StashWhenFailed` 和 `StashWhenWaitingForChildren`
- **`Recreate`、`Suspend`、`Resume`**：仅实现 `StashWhenWaitingForChildren`
- `Create`、`Terminate`、`Supervise`、`Watch`、`Unwatch`、`DeathWatchNotification`、`NoMessage`：不暂存（例如 `Terminate` 和 `DeathWatchNotification` 必须立刻穿透，否则 Actor 永远死不掉或等不到子 Actor 终止！）

在 [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) 中，`calculateState()` 每次只算出三种状态：

```java
private int calculateState() {
    if (childrenRefs() instanceof ChildrenContainer.TerminatingChildrenContainer terminating
            && terminating.reason() instanceof ChildrenContainer.WaitingForChildren) {
        return SuspendedWaitForChildrenState;
    }
    return mailbox().isSuspended() ? SuspendedState : DefaultState;
}
```

```mermaid
stateDiagram-v2
    [*] --> DefaultState: 0 (正常运行 / 不暂存)
    DefaultState --> SuspendedState: mailbox.isSuspended() [1 / 暂存 StashWhenFailed]
    SuspendedState --> SuspendedWaitForChildrenState: reason instanceof WaitingForChildren [2 / 暂存 StashWhenWaitingForChildren]
    SuspendedWaitForChildrenState --> SuspendedState: 子节点全终止 / 状态下降 → 重放 sysmsgStash
    SuspendedState --> DefaultState: resume 归零 / 状态下降 → 重放 sysmsgStash
    SuspendedWaitForChildrenState --> DefaultState: 直接恢复并终止等
```

看 `invokeAll` 的循环：每处理完一条系统消息就重新 `calculateState()`，**只有当 `newState < currentState`（状态严格下降）时**，才把头插的 `sysmsgStash` 整链反转压回 `todo` 链表头部优先重放！如果期间 Actor 已经 `isTerminated()`，剩下的 `todo` 会被全部 `sendAllToDeadLetters(todo)`。

### 3.1 `newActor` / `preRestart` / `postRestart` / `finishTerminate` 的严格顺序

结合 [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) 的 `faultRecreate`、`finishRecreate` 和 `finishTerminate`，完整的重启与死亡时序毫无二义性：

**重启链路（`Recreate`）：**
1. 若 `childrenRefs` 不是 `isNormal()`，退化为 `faultResume(null)`。
2. 若 `actor() == null`（首次创建都没成功），自动升级为 `faultCreate()`。
3. 否则进入 `faultRecreate`：**若 `!isFailedFatally()`**，调用旧实例 `aroundPreRestart(cause, currentMessage)`（默认解除 watch 并停止全部子 Actor，再调用 `postStop()`）。如果 `preRestart` 自己抛了异常，会包装为 `PreRestartException` 发布 Error 日志，然后**继续重启**！`finally` 里执行 `clearActorFields()`。
4. 若还有需要等待停止的子 Actor，设置 `ChildrenContainer.Recreation(cause)` 并等待最后一个 `DeathWatchNotification` 触发 `handleChildTerminated` → `finishRecreate`；否则直接调用 `finishRecreate(cause)`。
5. `finishRecreate` 内先 `resumeNonRecursive()` 并 `clearFailed()`，然后调用 `newActor()` 创建新实例并执行 `freshActor.aroundPostRestart(cause)`（默认调 `preStart()`）→ `checkReceiveTimeout(true)` → 若曾是 `FailedFatally` 则重置为 `NoFailedInfo.INSTANCE` → 向重启前的存活子 Actor 逐个发送 `restart(cause)`。

**那如果第 5 步的 `newActor()` 或 `postRestart()` 炸了怎么办？**

```java
} catch (Throwable error) {
    rethrowIfFatal(error);
    setFailedFatally();
    clearActorFields();
    handleInvokeFailure(new HashSet<>(survivors), new PostRestartException(self, error, cause));
    if (error instanceof InterruptedException) Thread.currentThread().interrupt();
}
```

这里就是 `FailedFatallyRef` 登场的时刻：
1. `setFailedFatally()` 把 `_failed` 置为 `FailedFatally.INSTANCE`。
2. `handleInvokeFailure` 里执行 `setFailed(self)` 时，发现已经是 `FailedFatally`，于是**保留致命标记**升级为 `FailedFatallyRef(self)`！
3. 把 `PostRestartException` 发给父节点。如果父节点不知情地回了 `Resume`，`faultResume` 会一眼识破 `isFailedFatally()`，发布 `"changing Resume into Restart after ..."` 并强行改道 `faultRecreate(causedByFailure)`；而下一轮 `faultRecreate` 看到 `isFailedFatally()` 也会聪明地跳过 `aroundPreRestart`，避免对一个根本没初始化好的尸体再调一次 `postStop()`！

**终止链路（`finishTerminate`）：**

在 `ActorCell.finishTerminate()` 中，嵌套 `try/finally` 锁死了**绝对不可颠倒的七步顺序**：
1. `terminatedActor.aroundPostStop()`（失败仅记 Error，不阻断后续）
2. **`dispatcher.detach(this)`**（减 `inhabitants`、原子换入 `deadLetterMailbox`、关闭并清理旧邮箱！）
3. `parent.sendSystemMessage(new DeathWatchNotification(self, true, false))`
4. `tellWatchersWeDied()`（**先通知所有非本地 Watcher，再通知所有本地 Watcher**，且跳过 `parent` 避免重复通知）
5. `unwatchWatchedActors()`（向自己正在观察的所有目标发 `Unwatch`，并退订 `AddressTerminatedTopic`）
6. `publishLifecycle("stopped")`
7. `clearActorFields()` 与 `clearFieldsForTermination()`（清 stash、换入 `terminatedProps`、置 `_actor = null`）

> [!NOTE]
> 正因为第 2 步严格排在第 3、4 步之前，所以当任何 Watcher 收到 `Terminated(ref)` 时，目标 Actor 的旧邮箱**一定已经完成关闭与清理，且已切换为 `deadLetterMailbox`**。

---

## 四、`DeathWatch`、控制消息与 `ReceiveTimeout` 三字段状态机

### 4.1 `watch` / `watchWith` / `DeathPactException` / `AddressTerminated`

[ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) 用两张邮箱线程私有的 `HashMap` 维护观察状态：
- `watching: Map<ActorRef, Optional<Object>>`：空 `Optional` 表示普通 `watch`（投递 `Terminated`）；有值表示 `watchWith`（Java 的 `Optional` 无法装 `null`，所以用私有哨兵 `NullCustomWatchMessage` 区分“自定义 `null` 消息”与“默认 `Terminated`”）。同一目标混用 `watch` / `watchWith` 或试图直接覆盖自定义消息，都会在 `checkWatchingSame` 抛出 `IllegalStateException`。
- `terminatedQueued: Map<ActorRef, Optional<Object>>`：解决“刚收到 `DeathWatchNotification` 把 `Terminated` 投进普通邮箱、但在消费前又调用了 `unwatch`”的经典竞态！
  - `watchedActorTerminated` 在向自身发 `Terminated` 后记入 `terminatedQueued`。
  - `unwatch` 会同步执行 `terminatedQueued.remove(actor)`。
  - 等 `autoReceiveMessage` 真正收到 `Terminated` 并进入 `receivedTerminated` 时，如果 `terminatedQueued.remove(...)` 返回 `null`，说明早已 unwatch，直接静默丢弃！
- **未处理的 `Terminated`**：在 [Actor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Actor.java) 的 `unhandled(message)` 中，只要是未处理的 `Terminated` 就会抛出 `DeathPactException(terminated.actor())`，默认监督策略会将其 `Stop`——这就是“监听了就必须负责处理”的契约。
- **远端节点失联**：一旦 `watching` 或 `watchedBy` 中出现非本地引用，`maintainAddressTerminatedSubscription` 会自动订阅 `AddressTerminatedTopic`；收到 `AddressTerminated(address)` 后，遍历 `watching` 为匹配的远端引用合成 `DeathWatchNotification(watched, ..., addressTerminated = true)`。

### 4.2 `PoisonPill` 与 `Kill`

在 `ActorCell.autoReceiveMessage` 中：
- `PoisonPill.getInstance()`：调用 `self.stop()`（发送 `Terminate` 系统消息，等队列里排在 `PoisonPill` 前面的普通消息消费完才触发优雅停止）。
- `Kill.getInstance()`：直接抛出无栈异常 `new ActorKilledException("Kill")`，走正常的监督流程（默认策略会 `Stop`，但如果父节点配了 `Restart`，`Kill` 反而会触发重启！）。
- `Identify`：回复 `new ActorIdentity(identify.messageId(), Optional.of(self))`。

### 4.3 `ReceiveTimeout` 三字段版本状态机

打开 [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) 中的 `ReceiveTimeoutState(Duration timeout, Cancellable task, int version)`，它用极简的三字段解决了“handler 内修改/取消 timeout”与“普通消息重排”的微妙竞争：

```java
private int cancelReceiveTimeoutIfNeeded(Object message) {
    ReceiveTimeoutState data = receiveTimeoutData;
    if (data != null && !(message instanceof NotInfluenceReceiveTimeout)) cancelReceiveTimeoutTask();
    return receiveTimeoutVersion();
}

private void checkReceiveTimeoutIfNeeded(Object message, int timeoutBeforeReceive) {
    boolean timeoutChanged = receiveTimeoutVersion() != timeoutBeforeReceive;
    if (receiveTimeoutData != null || timeoutChanged) {
        checkReceiveTimeout(!(message instanceof NotInfluenceReceiveTimeout) || timeoutChanged);
    }
}
```

规则干净利落：
1. `setReceiveTimeout(timeout)` **只更新 `timeout` 和递增 `version`**，不立刻启动定时任务；`setReceiveTimeout(null)` 表示取消（undefined）。
2. 每条普通或自动消息进入 `invoke` 前，只要未实现 `NotInfluenceReceiveTimeout`，就先取消旧定时任务（`version++`）并拍下 `timeoutBeforeReceive` 快照。
3. 消息处理完在 `finally` 里比较 `receiveTimeoutVersion() != timeoutBeforeReceive`：只要不是 `NotInfluenceReceiveTimeout`，或者 handler 内部亲自修改了 timeout，就会调用 `checkReceiveTimeout(...)` 重排一次性定时任务（发送 `new ReceiveTimeout(data.timeout)`，sender 为 `ActorRef.noSender`）。
4. **`ReceiveTimeout` 自身并未实现 `NotInfluenceReceiveTimeout`**，因此如果你收到它后既不取消 timeout 也不停机，它会一直周期性地重复触发。
5. `create`/`preStart` 和 `restart`/`postRestart` 之后会强制调用 `checkReceiveTimeout(true)`；`faultCreate` 和 `terminate` 会先 `setReceiveTimeout(null)` 并 `cancelReceiveTimeoutTask()`。

```mermaid
flowchart LR
    Msg["消息进入 invoke(envelope)"] --> Check{"实现 NotInfluenceReceiveTimeout?"}
    Check -->|"否"| Cancel["cancelReceiveTimeoutTask()\nversion++"]
    Check -->|"是"| Snap["记录 timeoutBeforeReceive"]
    Cancel --> Snap
    Snap --> Run["执行 autoReceiveMessage / receiveMessage"]
    Run --> Final{"version 变化 || 非标记消息?"}
    Final -->|"是且 timeout != null"| Sched["scheduler.scheduleOnce(timeout)\nversion++"]
    Final -->|"是且 timeout == null"| Stop["保持取消"]
    Final -->|"否"| Keep["原任务继续倒计时"]
```

### 4.4 `create()` 异常包装与 `Lifecycle` 回调汇总

在阅读监督日志时，最常见的困惑是“为什么同一个异常在不同阶段被包成了不同的外壳？”。直接对照 [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) 的真实包装规则就能秒懂：

| 发生阶段 | 包装异常类型 | 特殊处理与后续动作 |
| --- | --- | --- |
| `create()` / 构造函数 / `preStart()` 抛出 `InstantiationException` | `ActorInitializationException` | 给出专门诊断提示（检查是否为非静态内部类或缺少可访问的无参构造器） |
| `create()` / 构造函数 / `preStart()` 抛出其他 `NonFatal` | `ActorInitializationException` | 沿 `getCause()` 找到最深 `rootCauseOf` 写入错误消息；若曾创建实例则调用 `failActor()` 清理定时器与 `behaviorStack` |
| `create()` / `preStart()` 抛出 `InterruptedException` | `ActorInitializationException` | 恢复线程中断标志并标记 `"interruption during creation"` |
| `aroundPreRestart()` 抛出异常 | `PreRestartException` | 发布 `Error` 日志后**不阻断重启**，继续执行 `finishRecreate` |
| `newActor()` / `aroundPostRestart()` 抛出异常 | `PostRestartException` | 先 `setFailedFatally()` 与 `clearActorFields()`，再交给父节点裁决（若父节点返回 `Resume`，会被强制改道为 `faultRecreate`） |
| 普通 `invoke()` 抛出 `InterruptedException` | `ActorInterruptedException` | 包装后上报父节点，并在本地恢复线程中断标志 |

> [!TIP]
> 留意 `failActor()` 里的细节：如果 Actor 继承了 `AbstractActorWithTimers` 且在 `preStart()` 中启动了定时器后又抛出异常，`failActor()` 会先尽力调用 `owner.getTimers().cancelAll()` 再清空 `_actor` 与 `behaviorStack`，防止孤儿定时器在失败后继续泄漏消息。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) | `actor/ActorCell.scala`、`actor/dungeon/{FaultHandling,DeathWatch,ReceiveTimeout,Children}.scala` | `FailedInfo` 用 Java `sealed interface` 精确表达四态；`watching`/`terminatedQueued` 用邮箱线程私有的 `HashMap` 表达上游不可变 Map 更新；`NullCustomWatchMessage` 哨兵区分 `Some(null)` 与 `None`。 |
| [ChildrenContainer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/ChildrenContainer.java) | `actor/dungeon/ChildrenContainer.scala` | 嵌套在 `ChildrenContainer` 接口内，使用 Java `record` 表达 `Creation` / `Recreation`；保持 `VarHandle` CAS 发布。 |
| [SupervisorStrategy.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/SupervisorStrategy.java) / [OneForOneStrategy.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/OneForOneStrategy.java) / [AllForOneStrategy.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/AllForOneStrategy.java) | `actor/FaultHandling.scala` | 用 `Function<Throwable, Directive>` 表达 decider，负 `Duration` 表达 `Duration.Inf`；保留上游全部 Java API 构造重载。 |
| [ChildRestartStats.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ChildRestartStats.java) | `actor/dungeon/FaultHandling.scala` | 使用 `System.nanoTime()`；`windowMillis` 为正但不足 1ms 时夹紧为 1ms。 |
| [SystemMessage.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/dispatch/sysmsg/SystemMessage.java) 及各子类 | `dispatch/sysmsg/SystemMessage.scala` | `SystemMessage` 为 `sealed class`；`Failed` 同时实现 `StashWhenFailed` 和 `StashWhenWaitingForChildren`，`Recreate`/`Suspend`/`Resume` 仅实现后者。 |
| [FaultHandling.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/FaultHandling.java) / [Children.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/Children.java) / [DeathWatch.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/DeathWatch.java) / [ReceiveTimeout.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/ReceiveTimeout.java) | `actor/dungeon/*.scala` | 映射为纯协议接口，实现与状态统一收口于 `ActorCell`。 |

## 读完源码的实战直觉与避坑指南

1. **想“重启时保留现有子 Actor”，必须覆写 `preRestart`**：默认 `Actor.preRestart` 会把所有子 Actor 全部 `unwatch` 并 `stop` 再调用 `postStop()`，而且重启期间父 Actor 会卡在 `SuspendedWaitForChildrenState` 等子 Actor 死透才开始重建。
2. **永远别假设 `Kill` 等于“杀掉”或 `PoisonPill` 等于“立刻停”**：`Kill` 只是抛 `ActorKilledException`（父节点若配了 `Restart` 反而会复活）；`PoisonPill` 是普通邮箱消息，前面如果还积压了一万条业务消息，它就得排到第一万零一条才执行 `self.stop()`。
3. **用了 `watch` 就一定要匹配 `Terminated`**：哪怕你只想打一行日志，也别漏掉；否则 `Actor.unhandled` 会立刻抛出 `DeathPactException`，在默认监督策略下把**观察者自己**也一起 `Stop` 掉。
4. **配置 `OneForOneStrategy` 时留意负重试次数与时间窗的组合**：若想表达“无限重启”，请同时传 `maxNrOfRetries = -1` 和负 `withinTimeRange`（如 `Duration.ofNanos(-1)`），否则在 `ChildRestartStats` 中非负时间窗会把负重试数折算为每窗仅允许 `1` 次！

---

至此，Tapio Classic Actor 的核心内核（启动树 → 邮箱状态机 → 调度引擎 → 监督与故障恢复）已全部打通。下一篇我们把视线转向日常开发最顺手的“外围兵器库”：哈希时间轮调度器 `LightArrayRevolverScheduler`、`Patterns`（`ask` / `pipe` / `gracefulStop`）、带代数防串扰的 `Timers`、以及 `Stash` 与 `EventStream`。

[返回总目录](README.md) | [上一篇：03 · Dispatcher 调度引擎](03-dispatcher-and-virtual-threads.md) | [下一篇：05 · 时间轮、模式与工具箱](05-scheduler-patterns-and-actor-utilities.md)
