[返回总目录](README.md) | [下一篇：02 · 一条消息的奇幻漂流](02-mailbox-and-message-dispatch.md)

# 01 · 从 ActorSystem.create 开始：启动链路、Guardian 树与 ActorRef 的秘密

当你写下 `ActorSystem.create("demo")` 并调用 `system.actorOf(Props.create(MyActor.class), "worker")` 时，一行看似简单的工厂调用背后，其实暗藏着一个完整的微内核装配流程：如何打破 `Provider`、`Mailboxes` 与 `Dispatchers` 的构造循环依赖？为什么顶层 Actor 还没真正启动，外部就已经能安全地给它 `tell` 消息？为什么你在代码里直接 `new MyActor()` 会当场抛出 `ActorInitializationException`？

这篇源码导读以 Tapio（Apache Pekko Classic 的纯 Java 25 移植）的真实代码为准绳，顺着启动主线一路拆到 `ActorRef`、`UnstartedCell`、`Props`/`Deployer` 与 `Extension` 单例机制。

## 带着问题读源码

在打开类文件之前，先带着三个直击本质的疑问出发：

1. **先有鸡还是先有蛋？** `Mailboxes` 需要 `provider.deadLetters()`，`Dispatchers` 需要系统上下文，而 `LocalActorRefProvider` 创建 Guardian 树时又离不开 `Mailboxes` 和 `Dispatchers`。Tapio 是如何在零锁、不靠框架容器的情况下优雅解开这个循环依赖的？
2. **外部创建的 `ActorRef` 为什么能“抢跑”收消息？** 调用 `system.actorOf(...)` 返回后，你立刻调用 `ref.tell(msg, noSender)`，此时对应的 `ActorCell` 甚至可能还没在父节点完成挂载。消息去哪了？会不会乱序？
3. **为什么 Actor 既不能直接 `new`，它的 `context` 又能在构造函数里直接用？** 如果在 Actor 构造函数里再创建子 Actor 或触发异常，框架是怎么保证线程上的 `ActorContext` 不会串位污染的？

---

## 一、`ActorSystem.create`：两阶段启动如何解开循环依赖

对外入口 [ActorSystem.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSystem.java) 的重载最终都收敛到同一行：

```java
public static ActorSystem create(String name, Config config, ActorSystemSetup setups) {
    return new ActorSystemImpl(name, config, setups).start();
}
```

拆成“构造函数 + `start()`”本身就已经是第一层边界，但真正的玄机藏在 [ActorSystemImpl.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSystemImpl.java) 与 [LocalActorRefProvider.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LocalActorRefProvider.java) 的**两阶段初始化**里。

### 1.1 名称校验与前置基础设施

`ActorSystemImpl` 构造函数首先用正则 `^[a-zA-Z0-9][a-zA-Z0-9-_]*$` 校验 `name`，然后加载并合并 `reference.conf` 与应用配置，构造不可变的 `ActorSystem.Settings`（内部调用 `Config.checkValid(...)` 校验配置项，并检查 `run-by-actor-system-terminate=on` 与 `terminate-actor-system=off` 这类非法组合）。

接着它按固定顺序装配**无 Actor 依赖**的底座：

1. `dynamicAccess = createDynamicAccess()`（默认 `ReflectiveDynamicAccess`）
2. `eventStream = new EventStream(this, settings.DebugEventStream)`，并立即调用 `eventStream.startStdoutLogger(settings)` 安装同步兜底日志器
3. `logFilter`、`log` 与共享的 `MonitorableThreadFactory`

### 1.2 核心装配与 `Provider` 两阶段解耦

真正的微内核装配发生在 `try` 块内部（摘自 [ActorSystemImpl.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSystemImpl.java)）：

```java
this.scheduler = startedScheduler = createScheduler();
this.provider = startedProvider = createProvider();
this.mailboxes = new Mailboxes(settings, eventStream, provider.deadLetters());
this.dispatchers = new Dispatchers(settings, this);
this.dispatcher = startedDispatcher = dispatchers.defaultGlobalDispatcher();
this.coordinatedShutdown = startedShutdown = new CoordinatedShutdown(this);
provider.terminationFuture().whenComplete(this::finishTermination);
```

注意这里的关键设计：
- **阶段一（`new LocalActorRefProvider(this)`）**：只创建 `Deployer`、`rootPath`、`deadLetters`、`ignoreRef`、`tempNode` 和神秘的 `theOneWhoWalksTheBubblesOfSpaceTime`（下文详述），**绝不创建任何真正的 Guardian Actor**。因为此刻 `mailboxes` 和 `dispatchers` 还没诞生！
- **中场插入**：有了 `provider.deadLetters()` 之后，`Mailboxes` 才能构建全系统唯一的死信邮箱；紧接着 `Dispatchers` 完成注册表初始化并暴露 `defaultGlobalDispatcher()`。
- **阶段二（`start()` → `provider.init(this)`）**：所有 runtime 组件已经就绪，`LocalActorRefProvider.init` 才开始创建并启动 `/`、`/user`、`/system` 三棵真正的 Guardian 节点，建立 DeathWatch 关机链，最后启动默认 logger。

```mermaid
sequenceDiagram
    participant App as 调用方
    participant Sys as ActorSystemImpl
    participant Prov as LocalActorRefProvider
    participant MB as Mailboxes
    participant Disp as Dispatchers
    participant ES as EventStream

    App->>Sys: new ActorSystemImpl(name, config, setup)
    Sys->>Sys: 校验名称 / Settings / DynamicAccess
    Sys->>ES: new EventStream & startStdoutLogger
    Sys->>Sys: createScheduler()
    Sys->>Prov: createProvider() [阶段一: 仅建 deadLetters 等]
    Sys->>MB: new Mailboxes(settings, eventStream, deadLetters)
    Sys->>Disp: new Dispatchers(settings, this)
    Sys->>Sys: defaultGlobalDispatcher & CoordinatedShutdown
    App->>Sys: start()
    Sys->>Prov: provider.init(this) [阶段二: 建 Guardian 树]
    Prov->>Prov: start / → /user → /system
    Prov->>Prov: system watch user, root watch system
    Prov->>ES: startDefaultLoggers(system)
    Sys->>Sys: 创建 deadLetterListener & startUnsubscriber
    Sys->>Sys: registerPhaseActorSystemTerminate & loadExtensions
```

> [!TIP]
> 留意 `abortStartup(...)` 的细节：如果启动过程中抛出非致命异常，且 `guardian` **尚未创建**，它会直接关闭已创建的 `Scheduler` 和 `Dispatcher`；如果 `guardian` 已经存在并成功调用了 `stop()`，它**不会**强行关闭线程池，而是让系统顺着 Guardian 的 DeathWatch 终止链优雅释放资源，避免正在处理终止消息的 Actor 失去执行器。

另外，`start()` 里还会做四件收尾工作：
- 注册 `registerOnTermination(this::stopScheduler)`（内部用 LIFO 的 `AtomicReference<CompletableFuture<Terminated>>` 串联终止回调，保证按注册逆序执行）
- 当 `settings.LogDeadLetters > 0` 时，在 `/system/deadLetterListener` 创建死信监听器
- 启动 `eventStream.startUnsubscriber()`，用于监听订阅者死亡并自动退订
- 注册 `CoordinatedShutdown` 的 `PhaseActorSystemTerminate` 任务，并调用 `loadExtensions()`

---

## 二、Guardian 树与 `ActorPath`：谁在监督根节点？

打开 [LocalActorRefProvider.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LocalActorRefProvider.java) 的 `init(ActorSystemImpl system)`，一棵经典的 Actor 层级树立即呈现在眼前。

```mermaid
flowchart TD
    Bubble["/bubble-walker (MinimalActorRef)\ntheOneWhoWalksTheBubblesOfSpaceTime"] -->|"supervisor"| Root["/ (rootGuardian)\ninternal-dispatcher"]
    Root --> User["/user (guardian)\n业务 Actor 根"]
    Root --> Sys["/system (systemGuardian)\n系统服务根"]
    Root -.->|"getSingleChild 虚拟分流"| Temp["/temp (VirtualPathContainer)\nPromiseActorRef 等临时引用"]
    Root -.->|"getSingleChild 虚拟分流"| DL["/deadLetters (DeadLetterActorRef)\n死信归宿"]
    User --> AppA["/user/worker-a"]
    User --> AppB["/user/worker-b"]
    Sys --> DLL["/system/deadLetterListener"]
    Sys --> ESU["/system/EventStreamUnsubscriber"]
    Sys --> Log["/system/log1-DefaultLogger"]
    Sys -.->|"Watch"| User
    Root -.->|"Watch"| Sys
```

### 2.1 五个关键节点的设计哲学

- **`/`（`rootGuardian`）**：使用 `internal-dispatcher` 与默认邮箱。它覆写了 `getParent()` 返回 `this`（所以在路径查找 `..` 时会停在根），但它底层 `ActorCell` 的真正 `supervisor` 却是 `theOneWhoWalksTheBubblesOfSpaceTime`。它还覆写了 `getSingleChild(name)`，把 `"temp"`、`"deadLetters"` 和扩展注册的 `extraNames`（例如远程/集群的守护容器）直接分流出去，而无需为它们创建重量级 `ActorCell`。
- **`/bubble-walker`（`theOneWhoWalksTheBubblesOfSpaceTime`）**：一个极简的匿名 `MinimalActorRef`。它没有邮箱、没有线程，唯一职责是站在时空尽头守望 rootGuardian。一旦收到 `Failed`（根节点崩了）就记录错误并停止子节点；一旦收到 `DeathWatchNotification`（`rootGuardian` 彻底终止），就完成 `terminationPromise`，从而触发整个 `ActorSystem.whenTerminated`。
- **`/user`（`guardian`）**：所有应用 Actor 的根。默认使用 `internal-dispatcher` 与 `tapio.actor.guardian-supervisor-strategy` 指定的监督策略（通过 `dynamicAccess` 反射实例化 `SupervisorStrategyConfigurator`）。如果调用内部构造函数传入了自定义 `guardianProps`，`/user` 会改用自定义 Dispatcher 与 Mailbox，并且 `ActorSystemImpl.actorOf` 会直接拒绝从外部创建顶层 Actor。
- **`/system`（`systemGuardian`）**：存放 `deadLetterListener`、`EventStreamUnsubscriber` 和默认 logger。它**watch 着 `/user`**，而 `/` 又 **watch 着 `/system`**。
- **`/temp` 与 `/deadLetters`**：`/temp` 是 `VirtualPathContainer`，用原子自增的 `tempNumber` 经 `Helpers.base64` 生成 `prefix$...` 临时路径（例如 `Patterns.ask` 创建的 `PromiseActorRef`）；`/deadLetters` 则是接收所有死信的 `DeadLetterActorRef`。

正是那两条虚线 `Watch` 边，构成了 Tapio 无可挑剔的关机顺序：

1. `system.terminate()` 触发 `provider.guardian().stop()`（停 `/user`）
2. `/user` 停完所有业务 Actor 后向 `/system` 投递 `Terminated`
3. `SystemGuardian` 收到 `Terminated(guardian)` 后 `become(terminating())`，通知所有通过 `RegisterTerminationHook` 注册的钩子
4. 全部钩子完成后，调用 `eventStream.stopDefaultLoggers(system)`（确保停机前最后日志能刷出，且先退订再 stop 避免死信风暴），再 `context.stop(self)` 停 `/system`
5. `/` 收到 `Terminated(systemGuardian)` 后停止自身，向 `/bubble-walker` 发 `DeathWatchNotification`
6. `terminationPromise` 完成，`ActorSystemImpl.finishTermination` 触发 `stopScheduler()`（连带执行各 Dispatcher 的延迟关闭任务），最后完成 `whenTerminated`

### 2.2 `ActorPath` 与 `ActorRef` 的身份语义

[ActorPath.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorPath.java) 被声明为 Java 25 的 `sealed interface ActorPath permits RootActorPath, ChildActorPath`：

- [RootActorPath.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/RootActorPath.java)：`parent()` 返回自身，`uid()` 恒为 `UndefinedUid`（`0`）。
- [ChildActorPath.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ChildActorPath.java)：在构造时预计算 `toStringOffset`，拼接完整路径字符串时直接向预分配的 `StringBuilder` 反向填入各段名称，避免逐层拼接的临时对象；`hashCode()` 则内置了基于魔法常数的混合哈希函数，且 `equals` 与 `compareTo` 均从叶节点向根节点逆序比较。

更重要的是 [ActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorRef.java) 的身份契约：

```java
@Override
public final boolean equals(Object other) {
    return other instanceof ActorRef ref && path().equals(ref.path()) && path().uid() == ref.path().uid();
}
```

**路径相同不代表是同一个 Actor！** 每次 `ActorCell.makeChild` 都会用 `ThreadLocalRandom` 生成非 0 的随机 incarnation `uid`。如果一个名为 `/user/worker` 的 Actor 被停止后又重建了一个同名 Actor，两者的 `ActorPath` 相等，但 `uid` 不同，因此旧引用与新引用在 `equals`、`compareTo` 和 DeathWatch 里绝不会被混淆。

> [!NOTE]
> `ActorPath.validatePathElement` 规定普通用户 Actor 名称不得以 `$` 开头——这个前缀专门留给框架的自动命名（如 `ActorCell.randomName()` 生成的 `$a`、`$b`...，以及 `tempPath` 的 `prefix$...`）。字符集校验通过一张长度为 128 的 `PATH_CHAR_FLAGS` 位掩码查找表完成，支持 `%XX` 十六进制转义。

---

## 三、`LocalActorRef` vs `RepointableActorRef` + `UnstartedCell`

现在来揭开第二个核心问题：为什么 `system.actorOf` 返回的引用能安全地“抢跑”收消息？

在 [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) 的 `makeChild` 中，有一处极不起眼却至关重要的布尔参数 `async`：
- **`context.actorOf(...)`**：传 `async = false` → 直接创建 [LocalActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LocalActorRef.java)。因为父 Actor 正在自己的邮箱线程里执行，它同步完成 `reserveChild` → 创建 `LocalActorRef`（构造中即创建 `ActorCell` 并 `init(true, mailboxType)` 绑定邮箱、压入 `Create`、向 parent 发 `Supervise`）→ `initChild` → `child.start()`。
- **`system.actorOf(...)` / `systemActorOf(...)`**：传 `async = true` → 因为调用方是任意外部线程，绝不能跨线程直接篡改 Guardian 的内部状态！所以 [LocalActorRefProvider.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LocalActorRefProvider.java) 会返回一个 [RepointableActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/RepointableActorRef.java)。

### 3.1 双指针切换：`underlying` 与 `lookup`

`RepointableActorRef` 内部通过 `VarHandle` 维护了两个 `volatile Cell` 字段：
- `_cellDoNotCallMeDirectly`（`underlying()`）：消息投递与生命周期操作入口。
- `_lookupDoNotCallMeDirectly`（`lookup()`）：子引用路径查找入口（`getSingleChild`、`children`、`getChild`）。

它的 `initialize(true)` 动作非常干净：
1. 先把 `underlying` 和 `lookup` 都指向一个全新的 [UnstartedCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/UnstartedCell.java)。
2. 向 `supervisor`（即 `/user` 或 `/system` guardian）发送 `Supervise(this, async = true)` 系统消息。
3. 立即返回引用给调用方！此时你在外部线程调用 `ref.tell(msg, noSender)`，消息只会进入 `UnstartedCell` 内部的临时缓冲队列。

当 Guardian 线程真正处理到 `Supervise(child, true)` 时，会调用 `repointable.point(true)`（摘自 [RepointableActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/RepointableActorRef.java)）：

```java
Cell started;
try {
    started = newCell(unstarted);
} catch (Throwable failure) {
    if (!catchFailures || !NonFatal.apply(failure)) throw failure;
    MessageDispatcher safeDispatcher = system.dispatchers().defaultGlobalDispatcher();
    started = new ActorCell(system, this, props, safeDispatcher, supervisor).initWithFailure(failure);
}
swapLookup(started);
started.start();
unstarted.replaceWith(started);
```

这四步的**先后顺序**堪称并发编程教科书：

1. **构建真身**：创建 `ActorCell` 并调用 `init(false, mailboxType)`（注意异步路径不重复发 `Supervise`）。如果邮箱构造阶段就炸了，就用默认 Dispatcher 与无界邮箱创建一个携带 `ActorInitializationException` 的失败 Cell，确保异常能正常走监督流程，而不是卡死在 `UnstartedCell`。
2. **`swapLookup(started)`**：先放开子引用查找入口。
3. **`started.start()`**：把真 Cell 注册到 Dispatcher（`attach` 增加 inhabitants 并首次调度 `Create`）。
4. **`unstarted.replaceWith(started)`**：在 `ReentrantLock` 保护下排空缓冲消息，再执行 `self.swapCell(started)` 切换投递入口！

```mermaid
stateDiagram-v2
    [*] --> Unstarted: initialize(true) / 挂入 UnstartedCell
    Unstarted --> Unstarted: 外部 tell 进 queue (tryLock 超时转 deadLetters)
    Unstarted --> Unstarted: sendSystemMessage 压入侵入式 sysmsgQueue
    Unstarted --> LookupReady: supervisor 执行 point(true) / swapLookup(started)
    LookupReady --> Started: started.start() → replaceWith(started) 加锁排空
    Started --> [*]: swapCell(started) 后直达真实 ActorCell
```

### 3.2 `UnstartedCell` 排空时的精妙保序细节

仔细看 [UnstartedCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/UnstartedCell.java) 的 `drainSysmsgQueue` 与 `replaceWith`：
- 系统消息缓冲 `sysmsgQueue` 是一条头插侵入式链表（后来的在表头），所以排空时必须**先原地反转链表为 `ordered`**，再逐条 `unlink()` 后交给真 Cell，确保系统消息严格 FIFO。
- `replaceWith` 的循环是：**先排空系统消息 → 每弹出一条普通消息 → 再排空一次系统消息**，全部排空后才在 `finally` 里执行 `self.swapCell(cell)`。
- 为什么外部 `sendMessage` 用的是 `lock.tryLock(unstartedPushTimeout)`（配置项 `tapio.actor.unstarted-push-timeout`，默认 10 秒）而不是 `lock.lock()`？因为如果排空期间目标 Cell 正在做耗时操作，外部发送方不能被无限阻塞——超时后会发布一条 `Warning` 日志并将消息投递到 `deadLetters`；而若等待期间线程被中断，则通过 `ActorCell.throwUnchecked(interrupted)` 原样重抛 `InterruptedException`。

> [!WARNING]
> 在 [Dispatch.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/dungeon/Dispatch.java) 的 `init` 中，还会执行一次 `RequiresMessageQueue` 的**延迟复核**：如果 `mailboxType` 实现了 `ProducesMessageQueue` 且 Actor 声明了 `RequiresMessageQueue`，但实际创建出的队列不匹配，框架不会在 `init` 里直接抛出，而是把 `ActorInitializationException` 塞进 `Create` 系统消息里，延迟到 Actor 创建阶段由监督策略统一处理。

---

## 四、`ActorCell.contextStack`：为什么非用 `LinkedList` 存 `null` 哨兵？

解答第三个疑问：为什么不能在代码里直接 `new MyActor()`？答案就在 [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) 的 `newActor()` 与 [Actor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Actor.java) 的构造器之间。

```java
// ActorCell.java
static final ThreadLocal<LinkedList<ActorContext>> contextStack = ThreadLocal.withInitial(LinkedList::new);

protected Actor newActor() throws Exception {
    LinkedList<ActorContext> stack = contextStack.get();
    stack.addFirst(this);
    try {
        behaviorStack.clear();
        Actor instance = props().newActor();
        if (instance == null)
            throw ActorInitializationException.apply(self, "Actor instance passed to actorOf can't be null", null);
        if (behaviorStack.isEmpty()) behaviorStack.push(instance.receive());
        _actor = instance;
        return instance;
    } finally {
        if (!stack.isEmpty() && stack.peekFirst() == null) stack.removeFirst();
        if (!stack.isEmpty()) stack.removeFirst();
    }
}
```

再对照 [Actor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Actor.java) 的构造方法：

```java
protected Actor() {
    LinkedList<ActorContext> contextStack = ActorCell.contextStack.get();
    if (contextStack.isEmpty() || contextStack.peekFirst() == null) {
        throw new ActorInitializationException(
                "You cannot create an instance of [" + getClass().getName() + "] explicitly using the constructor (new). "
                        + "You have to use one of the 'actorOf' factory methods to create a new actor. See the documentation.");
    }
    context = contextStack.peekFirst();
    contextStack.addFirst(null);
    self = context.self();
}
```

这段配合堪称神来之笔：
1. `newActor()` 在调用 `props().newActor()` 之前，把当前 `ActorCell` 压入当前线程的 `contextStack` 栈顶。
2. `Actor()` 构造函数读出栈顶作为自己的 `context` 和 `self`，紧接着**立刻往栈顶压入一个 `null` 哨兵**！
3. 如果你在 `MyActor` 的构造函数里调皮地直接写了 `new ChildActor()`，内层 `Actor()` 看到栈顶是 `null`，当场就能抓包并抛出 `ActorInitializationException`。
4. 但如果你在 `MyActor` 构造函数里调用了合规的 `context.actorOf(...)`，子 Actor 的 `newActor()` 会再往栈顶压入新的 `ChildCell`，形成 `[ChildCell, null, ParentCell]` 的嵌套结构，互不干扰！
5. 为什么 Java 版必须用 `LinkedList` 而不是更快的 `ArrayDeque`？**因为 `ArrayDeque` 禁止插入 `null` 元素**，无法承载上游 Scala `List` 的 `null` 哨兵语义。

> [!NOTE]
> 顺带留意 `behaviorStack` 的处理：`newActor()` 先 `clear()`，只有当构造函数**没有**调用过 `context.become(...)` 时，才会把 `instance.receive()` 压入栈顶。这使得构造函数里主动切换的初始 behavior 在首次创建和 `restart` 后都能完整保留。

---

## 五、`Props`、`Deployer` 与 `WildcardIndex`：配置覆盖链怎么落地

创建一个 Actor 时，它最终使用哪个 `Dispatcher` 和哪个 `Mailbox`？答案由 [Props.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Props.java)、[Deployer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Deployer.java) 与 [WildcardIndex.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/util/WildcardIndex.java) 共同决定。

- **`Props`**：不可变描述对象，保存 `Deploy`、`clazz`、`args`（不可变列表，允许元素为 `null`）与 `Creator<? extends Actor>`。用 `Props.create(clazz, args...)` 时，它会遍历 `getDeclaredConstructors()`，把基本类型装箱后做唯一性匹配（`null` 不匹配基本类型；0 个或多个匹配都会抛 `IllegalArgumentException`）。
- **`Deployer`**：启动时读取 `tapio.actor.deployment` 配置段（跳过 `default` 子段），将配置键按去掉开头的 `/` 切片后存入 `AtomicReference<WildcardIndex<Deploy>>`，支持运行期通过 CAS 无锁动态 `deploy(Deploy)`。查找时会**先去掉 `ActorPath` 的 guardian 首段**（所以 `/user/foo` 对应配置键 `/foo`）。
- **`WildcardIndex`**：由两棵不可变前缀树组成——`wildcardTree`（精确匹配、单段通配 `*`、前缀通配如 `worker-*`）和 `doubleWildcardTree`（末尾 `**` 匹配剩余全部路径）。查找顺序严格为：
  1. 先走 `wildcardTree`（精确键 → `*` → 最长前缀匹配）
  2. 命中不到再走 `doubleWildcardTree`（允许沿途记录备用 `**` 分支作为兜底）
  3. 禁止把 `**` 当作元素后缀（如 `/user/actor**` 会抛 `IllegalArgumentException`）

在 `LocalActorRefProvider.resolveProps` 中，最终覆盖优先级非常简单清晰：**部署配置（`Deployer`） > 代码绑定（`Props`） > 默认值**；如果 `dispatcher` 配置为 `..`（`Deploy.DispatcherSameAsParent`），则直接复用父 Actor 的 Dispatcher。

---

## 六、`Extension` 并发单例与 `DynamicAccess`

框架的扩展机制（例如 `CoordinatedShutdown`、`AddressTerminatedTopic`、自定义配置中心）都建立在 [Extension.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Extension.java) 与 [ActorSystemImpl.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSystemImpl.java) 的 `registerExtension` 之上。

这里没有使用全局 `synchronized` 锁（防止一个慢扩展阻塞整个 `ActorSystem` 的所有其他扩展加载），而是采用经典的 **`ConcurrentHashMap` + `CountDownLatch` 占位模式**：

```java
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
```

三种状态在同一个 `ConcurrentHashMap<ExtensionId<?>, Object>` 中流转：
1. **初始化中**：占位符是 `CountDownLatch(1)`。其他线程调用 `findExtension` 看到 latch 时，按 `tapio.actor.creation-timeout` 有界等待（循环吞掉中断并在 `finally` 恢复中断标志），超时抛 `IllegalStateException`。
2. **成功**：`replace` 为真实的 `Extension` 实例并 `countDown()`，等待线程递归 `findExtension(ext)` 直接读出单例。
3. **失败**：`replace` 为抛出的 `Throwable` 并 `countDown()`，后续访问都会重抛同一个原始异常，绝不会半成品重试。

此外，在 `start()` 末尾会自动加载两个配置列表：`tapio.library-extensions`（加载失败直接中断启动）和 `tapio.extensions`（加载失败记日志并跳过）。

底层反射全部收口在 [ReflectiveDynamicAccess.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ReflectiveDynamicAccess.java) 中：它用双层 `ConcurrentHashMap` 缓存构造器的 `MethodHandle`（统一适配成 `(Object[]) -> Object` 签名），并用另一张缓存表保存静态 `MODULE$` 字段的 `VarHandle`（兼容 Scala object 单例类命名约定 `fqcn$`）。按顺序尝试 `lookup` → `publicLookup` → `MethodHandles.privateLookupIn`，兼顾性能与模块封装边界。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [ActorSystem.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSystem.java) / [ActorSystemImpl.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorSystemImpl.java) | `actor/.../actor/ActorSystem.scala` | 内部配置键集中收口于 `ConfigKeys`（`tapio.*`）；终止回调链用 `AtomicReference<CompletableFuture<Terminated>>` 保留 LIFO 语义；`Extension` 注册逻辑一致。 |
| [LocalActorRefProvider.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LocalActorRefProvider.java) | `actor/.../actor/ActorRefProvider.scala` | `terminationFuture` 返回只读 `CompletionStage`；`resolveActorRef` 保留本地 `EmptyLocalActorRef` 与死信分流。 |
| [ActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorRef.java) / [LocalActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/LocalActorRef.java) | `actor/.../actor/ActorRef.scala` | `equals`/`hashCode`/`compareTo` 严格包含 path 与 UID；`stop`/`isTerminated` 归属 `InternalActorRef`。 |
| [RepointableActorRef.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/RepointableActorRef.java) / [UnstartedCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/UnstartedCell.java) | `actor/.../actor/RepointableActorRef.scala` | 用 `VarHandle` 替代 Scala 侧 unsafe/AtomicReferenceFieldUpdater；`UnstartedCell` 保留 `ReentrantLock` + `LinkedList` + 侵入式系统消息链表。 |
| [ActorCell.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorCell.java) / [Actor.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Actor.java) | `actor/.../actor/ActorCell.scala`、`Actor.scala` | `contextStack` 用 `LinkedList` 替代 `ArrayDeque` 以容纳 `null` 哨兵；`Actor` 映射为抽象类而非 trait。 |
| [ActorPath.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ActorPath.java) / [RootActorPath.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/RootActorPath.java) / [ChildActorPath.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ChildActorPath.java) | `actor/.../actor/ActorPath.scala` | 使用 Java `sealed interface` 精确约束子类型；保留 `toStringOffset` 零拷贝拼接与混合哈希。 |
| [Props.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Props.java) | `actor/.../actor/Props.scala` | 用 `Class.getDeclaredConstructors()` 做装箱后唯一匹配；`args()` 返回不可变且允许 `null` 的列表。 |
| [Deployer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Deployer.java) / [WildcardIndex.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/util/WildcardIndex.java) | `actor/.../actor/Deployer.scala`、`actor/.../actor/WildcardIndex.scala` | 包位置放在 `util` 而非 `actor`；匹配顺序（精确 → `*` → 最长前缀 → `**`）与上游一致。 |
| [Extension.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/Extension.java) / [ReflectiveDynamicAccess.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/actor/ReflectiveDynamicAccess.java) | `actor/.../actor/Extension.scala`、`ReflectiveDynamicAccess.scala` | 用 `Class<T>` 与 `List<Map.Entry<Class<?>, Object>>` 替代 Scala `ClassTag`/`Try`；内部复用 `MethodHandle`/`VarHandle` 缓存。 |

## 读完源码的实战直觉与避坑指南

1. **不要把 `system.actorOf` 返回当成“构造已完成”**：`RepointableActorRef` 是异步激活的，`unstarted-push-timeout` 默认 10 秒。如果应用在启动瞬间向一个尚未完成激活的顶层 Actor 狂灌消息且 Guardian 刚好繁忙，锁超时后的消息会被静默转进 `deadLetters`。
2. **自定义 `Extension` 的 `createExtension` 绝不能阻塞过久，更不要互相等对方**：`findExtension` 会按 `tapio.actor.creation-timeout` 等待占位 latch，循环依赖会直接把启动卡到超时失败；而且失败的 `Throwable` 会被永久缓存进 `extensions` Map。
3. **不要在 Actor 构造函数之外复用 `Props` 里捕获的可变状态，也不要手动 `new Actor`**：`Props` 是可共享的配方，重启时会重复调用 `newActor()`；在构造函数里用 `context.actorOf` 是安全的，因为 `contextStack` 已经正确压栈，但千万别把 `this` 暴露给外部线程。
4. **排障时认准 `name#uid`**：如果日志里出现相同路径却收不到预期消息或 `DeathWatch` 不匹配，优先检查是否发生了“同名重建”——在 `ActorRef.equals` 眼里，没有相同 `uid` 就是两个完全不同的 Actor。

---

下一篇我们沿着 `ref.tell(msg, sender)` 这行最日常的代码继续往下钻，看看一条消息如何穿越 `Envelope`、`Dispatcher` 和 `Mailbox` 的位掩码状态机，以及 `BatchingExecutor` 如何把成百上千次嵌套投递“顺手”合并在同一条线程里跑完。

[返回总目录](README.md) | [下一篇：02 · 一条消息的奇幻漂流](02-mailbox-and-message-dispatch.md)
