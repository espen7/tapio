[返回总目录](README.md) | [上一篇：11 · Cluster 核心（下）](11-cluster-split-brain-resolver.md) | [下一篇：13 · Distributed Data](13-distributed-data-crdt.md)

# 12 · Cluster Singleton：最老节点交接协议、租约保护与 Proxy 缓冲

在分布式 Actor 系统里，我们总是希望“一切无中心、处处可水平扩展”。但现实业务里总有少数角色天生排斥多活：全集群唯一的定时调度器、分布式锁协调者，以及下一篇之后的主角——`Cluster Sharding` 的 `ShardCoordinator`。

既然 `Cluster`（第 10~11 篇）已经帮我们维护了最终一致的成员视图，还配备了 Split Brain Resolver（SBR）防脑裂，那“全集群只跑一个实例”听起来似乎很简单：每台节点各自看一眼集群里谁最老，最老的那个启动单例 Actor 不就行了吗？

## 带着问题读源码

在翻开 [ClusterSingletonManager.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManager.java) 之前，先带着这三个直击分布式痛点的问题思考：

1. **网络分区与滚动发布时，新最老节点凭什么不等旧节点彻底停下就贸然启动单例？** 成员视图是 Gossip 异步传播的，“A 认为自己是最老”和“B 认为自己还是最老”完全可能在几百毫秒内同时成立。
2. **就算有了握手协议，如果旧节点挂死、或者外部 Lease 的获取回调延迟返回怎么办？** 如何防止“上一代获取租约的异步回调”在状态切换后悄悄把单例拉起来造成双活？
3. **业务方持有的 `ClusterSingletonProxy` 如何在主节点迁移期间做到尽可能无感？** 过期的 `Identify` 探测回包混进邮箱时如何精准丢弃？

下面我们沿着 `tapio-cluster-tools` 的源码，把这三个问题的精巧答案逐层剥开。

---

## 一、为什么“最老节点”是唯一且确定的？

Cluster Singleton 选择承载节点时，**不依赖 Leader**（因为 Leader 按地址字典序决定，新节点加入随时可能抢走 Leader，导致单例频繁抖动），而是按成员加入集群的**年龄（age）**排序——只要老节点不离开，新节点加入永远不会触发迁移。

[ClusterSingletonManager.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManager.java) 和 [ClusterSingletonProxy.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonProxy.java) 都维护了一个 `NavigableSet<Member> membersByAge = new TreeSet<>(AGE_ORDERING)`，比较器实现简洁而严密：

```java
private static final Comparator<Member> AGE_ORDERING = (a, b) -> {
    if (a.uniqueAddress().equals(b.uniqueAddress())) return 0;
    if (a.isOlderThan(b)) return -1;
    if (b.isOlderThan(a)) return 1;
    return a.uniqueAddress().compareTo(b.uniqueAddress());
};
```

这里有两个极易忽略的工程细节：

- **反对称性与唯一全序**：当两个成员 `upNumber` 相同（极罕见的并发 Up）时，退回到 `a.uniqueAddress().compareTo(b.uniqueAddress())`，保证 `TreeSet` 不会误判两个不同节点“相等”而吞掉其中一个成员，也不违反 `Comparator` 反对称契约。
- **角色与数据中心过滤**：`onSnapshot` / `addMember` / `removeMember` 都会校验 `matchesRole(m) && m.dataCenter().equals(cluster.selfDataCenter())`，并且快照只接纳 `MemberStatus.Up` 与 `MemberStatus.Leaving`。换句话说，单例只在同 DC 且具备指定 `role`（见 [ClusterSingletonManagerSettings.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManagerSettings.java)）的节点之间接力。如果当前节点启动 Manager 时不具备配置的 `role`，构造函数会直接抛出 `IllegalArgumentException`。

另外，`ClusterSingletonManager.props(...)` 与 `ClusterSingletonProxy.props(...)` 都显式绑定了 `Dispatchers.InternalDispatcherId` 和 `Deploy.local`。前者确保即使业务线程池打满，单例交接控制面消息依然能够及时得到调度；后者防止管理器或代理本身被远程部署到别的节点。

---

## 二、ClusterSingletonManager 的完整 9 态 FSM

虽然 [ClusterSingletonManager.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManager.java) 继承的是 `AbstractLoggingActor`（直接用 `private State state` 管理），但它本质上是一台严谨的 9 状态有限状态机：`START`、`YOUNGER`、`BECOMING_OLDEST`、`ACQUIRING_LEASE`、`OLDEST`、`WAS_OLDEST`、`HANDING_OVER`、`STOPPING`、`END`。

```mermaid
stateDiagram-v2
    [*] --> START
    START --> YOUNGER: "收到快照或自身 MemberUp"
    YOUNGER --> BECOMING_OLDEST: "selfIsOldest 且 previousOldest != null"
    YOUNGER --> ACQUIRING_LEASE: "selfIsOldest 且配置了 lease"
    YOUNGER --> OLDEST: "selfIsOldest 且无 lease 与前任"
    YOUNGER --> END: "selfExited"

    BECOMING_OLDEST --> YOUNGER: "不再是最老节点"
    BECOMING_OLDEST --> ACQUIRING_LEASE: "HandOverDone 或 DelayedMemberRemoved (有 lease)"
    BECOMING_OLDEST --> OLDEST: "HandOverDone 或 DelayedMemberRemoved (无 lease)"

    ACQUIRING_LEASE --> OLDEST: "AcquireLeaseCompleted(acquired=true)"
    ACQUIRING_LEASE --> WAS_OLDEST: "失去最老地位且 singleton != null"
    ACQUIRING_LEASE --> YOUNGER: "失去最老地位且 singleton == null"
    ACQUIRING_LEASE --> HANDING_OVER: "收到 HandOverToMe"
    ACQUIRING_LEASE --> STOPPING: "selfExited(单节点) 或 selfDowned"

    OLDEST --> WAS_OLDEST: "新老序变化 (!selfIsOldest)"
    OLDEST --> ACQUIRING_LEASE: "AcquiredLeaseLost"
    OLDEST --> HANDING_OVER: "收到 HandOverToMe"
    OLDEST --> STOPPING: "selfExited(单节点) 或 selfDowned"

    WAS_OLDEST --> HANDING_OVER: "收到 HandOverToMe"
    WAS_OLDEST --> STOPPING: "TakeOverRetry 超限且 exiting/terminated"
    WAS_OLDEST --> END: "DelayedMemberRemoved(newOldest) 或 selfExited"

    HANDING_OVER --> END: "singleton 终止且 (selfExited || hadTargets)"
    HANDING_OVER --> YOUNGER: "singleton 终止且无目标节点"

    STOPPING --> END: "singleton 终止"
    END --> [*]
```

理解这张图只需要抓住一条主线：

- **向上接管链**：`YOUNGER` → `BECOMING_OLDEST`（等待旧主确认）→（可选 `ACQUIRING_LEASE`）→ `OLDEST`。
- **向下退位链**：`OLDEST` → `WAS_OLDEST`（主动提醒新主接管）→ `HANDING_OVER`（停止旧单例并等待 `Terminated`）→ `END`（或未退出时回 `YOUNGER`）。
- **紧急终止链**：`selfDowned()` 或单节点 `selfExited` 直接切入 `STOPPING`，向旧单例发 `terminationMessage(false)`，等它终止后切到 `END`。

下面摘录 `evaluateOldest()` 的核心骨架（位于 [ClusterSingletonManager.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManager.java)），能一眼看清节点视角下的全部抢占与退位分支：

```java
Member currentOldest = membersByAge.first();
boolean selfIsOldest = currentOldest.uniqueAddress().equals(cluster.selfUniqueAddress());

switch (state) {
    case START, YOUNGER -> {
        if (selfIsOldest && !selfExited) {
            if (previousOldest == null
                    || previousOldest.uniqueAddress().equals(cluster.selfUniqueAddress())) {
                tryStartOldest();
            } else {
                state = State.BECOMING_OLDEST;
                sendHandOverToMe();
                scheduleHandOverRetry(1);
            }
        } else {
            previousOldest = currentOldest;
        }
    }
    case OLDEST -> {
        if (!selfIsOldest) {
            newOldest = currentOldest;
            transitionTo(State.WAS_OLDEST);
            sendTakeOverFromMe();
            scheduleTakeOverRetry(1);
        }
    }
    case BECOMING_OLDEST -> {
        if (!selfIsOldest) {
            cancelRetry();
            previousOldest = currentOldest;
            transitionTo(State.YOUNGER);
        }
    }
    case ACQUIRING_LEASE -> {
        if (!selfIsOldest) {
            newOldest = currentOldest;
            transitionTo(State.WAS_OLDEST);
            if (singleton != null) {
                sendTakeOverFromMe();
                scheduleTakeOverRetry(1);
            } else {
                previousOldest = currentOldest;
                transitionTo(State.YOUNGER);
            }
        }
    }
    case WAS_OLDEST -> newOldest = currentOldest;
    case HANDING_OVER, STOPPING, END -> { }
}
```

逐段读下来，这段代码把三个关键边界锁死了：
- **首次启动免握手**：当集群第一个节点自己成为最老节点时，`previousOldest` 为 `null`，直接走 `tryStartOldest()`，无需向不存在的前任发消息；
- **`BECOMING_OLDEST` 可回退**：新晋候选在等待旧主交接期间，如果视野里又冒出更老的节点，立即取消重试并退回 `YOUNGER`；
- **`ACQUIRING_LEASE` 区别有无运行实例**：如果是在“首次抢租”阶段丢掉最老地位（`singleton == null`），直接退回 `YOUNGER` 并在 `transitionTo` 里预约释放延迟获租；如果是在“丢租后旧单例尚未彻底停稳”期间丢掉最老地位（`singleton != null`），必须先进入 `WAS_OLDEST` 并向新主发送 `TakeOverFromMe`，防止旧单例还没停新单例就起来。

> [!NOTE]
> `ClusterSingletonManager` 支持通过内部包装 `Internal.TerminationMessages(Object normal, Object leaseLost)` 区分“正常退位/交接停止”和“租约丢失强制停止”。下一篇之后我们会看到，`ClusterSharding` 正是用它给协调器单例传入 `ShardCoordinator.Internal.Terminate.INSTANCE`（正常）和 `PoisonPill.getInstance()`（丢租约）！

还有两个容易踩坑但源码刻意为之的语义：

1. **在 `OLDEST` 状态下，如果单例 Actor 自己崩溃或主动停掉，Manager 不会自动重启它**：看 `onTerminated(Terminated t)`，它只处理 `HANDING_OVER`、`STOPPING` 与 `ACQUIRING_LEASE` 三种状态；处于 `OLDEST` 时只是置 `singleton = null` 并记录日志。如果你希望业务单例具备自愈重启能力，应当在外层包一层 `BackoffSupervisor`（这正是 `ClusterSharding` 托管协调器的做法）。
2. **`selfExited` 与 `CoordinatedShutdown` 的协同**：构造函数在 `CoordinatedShutdown.PhaseClusterExiting` 注册了 `singleton-exiting-<name>` 任务，向自身投递 `SelfExiting.INSTANCE`。如果当前节点是 `OLDEST` 且集群里还有其他节点（`membersByAge.size() > 1`），它**不会立刻杀掉单例**，而是耐心等待新最老节点发起 `HandOverToMe` 握手；只有在仅剩自己时才走 `stopSingletonForExit()`。

---

## 三、优雅交接协议：HandOver / TakeOver 与 `removalMargin` 兜底

集群成员滚动重启或旧最老节点主动 `leave` 时，新旧两台 `ClusterSingletonManager` 会通过 4 条零载荷控制消息完成交接。为了节省网络带宽，[ClusterSingletonMessageSerializer.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/protobuf/ClusterSingletonMessageSerializer.java) 把它们编解码为空字节数组，仅靠单字符 manifest 区分：

| 控制消息 | Manifest | 方向 | 语义 |
| --- | --- | --- | --- |
| `HandOverToMe` | `"A"` | 新最老 → 旧最老 | 请求接管，实现 `DeadLetterSuppression` |
| `HandOverInProgress` | `"B"` | 旧最老 → 新最老 | 确认已开始停止旧单例，取消新主重试 |
| `HandOverDone` | `"C"` | 旧最老 → 新最老 | 旧单例已彻底 `Terminated`，允许新主启动 |
| `TakeOverFromMe` | `"D"` | 旧最老 → 新最老 | 旧主发现自己退位时反向催促新主来接管 |

下面是一次完整的优雅交接与代理切换时序：

```mermaid
sequenceDiagram
    participant Old as "旧最老 Manager (OLDEST -> WAS_OLDEST)"
    participant OldS as "旧 Singleton Actor"
    participant New as "新最老 Manager (YOUNGER -> BECOMING_OLDEST)"
    participant Proxy as "ClusterSingletonProxy"

    Note over Old,New: "旧节点 Leaving/Exiting，新节点视图更新"
    Old->>New: "TakeOverFromMe (D)"
    New->>Old: "HandOverToMe (A)"
    Old->>New: "HandOverInProgress (B) (取消 HandOverRetry)"
    Old->>OldS: "terminationMessage(normal)"
    Note over Old: "进入 HANDING_OVER"
    OldS-->>Old: "Terminated"
    OldS-->>Proxy: "Terminated (清空 singleton，缓冲新消息)"
    Old->>New: "HandOverDone (C)"
    Note over Old: "进入 END (或 YOUNGER)"
    New->>New: "校验 sender == previousOldest"
    New->>New: "tryStartOldest() -> 创建新 Singleton"
    Proxy->>New: "Identify(identifyId) 定期探测"
    New-->>Proxy: "ActorIdentity(identifyId, Some(newRef))"
    Proxy->>Proxy: "watch(newRef) + cancelIdentify() + flushBuffer()"
```

### 如果旧节点没有回应，交接怎么收场？

真实生产环境里旧节点可能已经 JVM 假死或断网。`ClusterSingletonManager` 用两套对称的防卡死机制兜底：

1. **重试上限与 `ClusterSingletonManagerIsStuck`**：
   在构造期计算 `ratio = removalMargin / handOverRetryInterval`（`tapio.cluster.singleton.hand-over-retry-interval` 默认 `1s`，`min-number-of-hand-over-retries` 默认 `15`）：
   - `maxHandOverRetries = Math.max(minRetries, (int) ratio + 3)`
   - `maxTakeOverRetries = Math.max(1, maxHandOverRetries - 3)`
   如果 `HandOverRetry` 超过 `maxHandOverRetries` 或 `TakeOverRetry` 超过 `maxTakeOverRetries`，Manager 会直接抛出 [ClusterSingletonManagerIsStuck.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManagerIsStuck.java)（继承 `TapioException`），把异常交给监督策略处理。
2. **`DelayedMemberRemoved` 兜底接管**：
   当收到旧节点的 `MemberRemoved` 事件时，Manager 并不会立刻启动新单例——因为旧节点可能还在执行优雅停机或网络尚未完全断开。它会先通过 `scheduleDelayedMemberRemoved(m)` 调度一个延迟 `removalMargin`（若未显式配置则回退至 `cluster.downingProvider().downRemovalMargin()`）的 `DelayedMemberRemoved(m)`。只有等待这段冷静期后仍处于 `BECOMING_OLDEST` 且 `previousOldest` 正是 `m`，新节点才会调用 `tryStartOldest()` 接管。
3. **防御伪造/过期 `HandOverDone` 与未退出 `YOUNGER`**：
   `onHandOverDone(ActorRef sender)` 会严格核验 `isSameNode(sender, previousOldest)`，防止迟到的第三方旧消息误触发启动；而在 `YOUNGER` 状态下收到 `HandOverToMe` 时，仅当自身状态既不是 `Leaving` 也不是 `Exiting` 才立即回复 `HandOverDone`。

---

## 四、租约保护：代次隔离与 `PendingLeaseReleases`

在极端网络分区或长时间 GC 停顿场景下，即使有 SBR 和 `removalMargin`，仍可能出现两代主节点短暂重叠。因此 `ClusterSingletonManager` 支持配置外部分布式租约（`tapio.cluster.singleton.use-lease` 与 `lease-retry-interval`，默认 `5s`）。

在源码中，租约不是简单地加个 `if (lease.acquire())`，而是做了两道**防双活纵深防御**：

### 1. 全局单调代次 `leaseAcquireAttempt`

考虑这样一个竞态：
1. 节点进入 `ACQUIRING_LEASE`，发起异步 `lease.acquire()`（记为 attempt #1）。
2. 节点短暂失去最老地位离开 `ACQUIRING_LEASE`，或收到 `AcquiredLeaseLost`，随后又重新进入 `ACQUIRING_LEASE` 发起 attempt #2。
3. 此时 attempt #1 的 `AcquireLeaseCompleted(1, true, null)` 才迟迟抵达邮箱！

看 [ClusterSingletonManager.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManager.java) 如何用全局 `AtomicLong nextGlobalLeaseAcquireAttempt` 彻底隔离过期回调：

```java
private void onAcquireLeaseCompleted(AcquireLeaseCompleted result) {
    if (state != State.ACQUIRING_LEASE || result.attempt() != leaseAcquireAttempt) {
        log().debug("Ignoring result [{}] of abandoned lease acquire in [{}]", result.acquired(), state);
        return;
    }
    leaseRequestInProgress = false;
    leaseAcquireInProgress = null;
    if (result.failure() != null) {
        log().warning("Failed to acquire singleton lease [{}]: {}",
                lease.getSettings().leaseName(), result.failure().getMessage());
    }
    if (result.acquired()) {
        holdingLease = true;
        tryStartOldest();
    } else {
        leaseAcquireAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
        scheduleLeaseRetry();
    }
}
```

同理，在 `transitionTo(State next)` 中，一旦离开 `ACQUIRING_LEASE` 且目标不是 `OLDEST`，只要 `leaseRequestInProgress` 为 `true`，就会立刻调用 `releaseLeaseIfAcquired()`——在那个尚未完成的 `CompletionStage<Boolean>` 完成后如果发现 `acquired == true`，立即补发一次 `lease.release()`！而在 `onLeaseLost` 中也会比对 `state != State.OLDEST || lost.attempt() != leaseAcquireAttempt`，防止旧代次的租约丢失回调误杀新代次正在正常运行的单例。

### 2. 系统级串行释放跟踪 `PendingLeaseReleases`

假设上一轮 Manager 离开 `OLDEST`（或被停止）时调用了 `lease.release()`，但底层远端存储（如 K8s API / Etcd）的释放请求还在飞行中。如果同一 JVM 内的下一轮获取（例如重启后的新 Manager 实例）不等待它完成就立刻再调 `acquire()`，可能会被远端拒绝，甚至导致“旧释放把新获取刚拿到的租约误释放掉”的灾难。

[PendingLeaseReleases.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/PendingLeaseReleases.java) 是一个按 **`Lease` 对象引用身份**（`this.lease == that.lease` 与 `System.identityHashCode(lease)`）索引的系统级扩展：

```java
void register(Lease lease, CompletionStage<Done> release) {
    CompletableFuture<Done> future = release.toCompletableFuture();
    if (future.isDone()) {
        return;
    }
    LeaseInstance key = new LeaseInstance(lease);
    CompletableFuture<Done> combined = pending.compute(key, (k, previous) -> {
        CompletableFuture<Done> safe = future.handle((ignored, err) -> Done.done());
        return previous == null ? safe : previous.thenCompose(ignored -> safe);
    });
    combined.whenComplete((ignored, err) -> pending.remove(key, combined));
}
```

`tryAcquireLease()` 每次向外部请求租约前，会先检查 `PendingLeaseReleases.INSTANCE.get(system).completed(lease).isDone()`；如果尚未完成，就进入 `waitingForLeaseReleases = true` 状态并挂接 `whenComplete` 发回 `PendingLeaseReleasesCompleted(id)`，直到所有在途释放串行排空后，才真正发起新一轮 `lease.acquire(...)`。

再看 `releaseLeaseIfAcquired()` 的兜底写法：

```java
private void releaseLeaseIfAcquired() {
    CompletionStage<Boolean> inProgress = this.leaseAcquireInProgress;
    this.leaseAcquireInProgress = null;
    this.leaseRequestInProgress = false;
    this.leaseAcquireAttempt = NO_LEASE_ACQUIRE_ATTEMPT;
    if (inProgress != null) {
        CompletionStage<Done> done = inProgress.thenCompose(acquired ->
                Boolean.TRUE.equals(acquired)
                        ? lease.release()
                        : CompletableFuture.completedFuture(Boolean.FALSE))
                .handle((released, err) -> {
                    if (err != null) {
                        log().warning("Failed to release singleton lease [{}]: {}",
                                lease.getSettings().leaseName(), err.getMessage());
                    }
                    return Done.done();
                });
        PendingLeaseReleases.INSTANCE.get(getContext().system()).register(lease, done);
    }
}
```

这里最妙的是把“等待旧 `acquire` 结束 + 若真的获租则补发 `release`”整条链条也登记进了 `PendingLeaseReleases`——这样哪怕外部存储要 3 秒后才慢吞吞回复 `acquired = true`，这 3 秒内同进程任何新起的 `ClusterSingletonManager` 都不会抢跑发起冲突获取，彻底封死了延迟获租双活的缝隙。

> [!TIP]
> 注意 `PendingLeaseReleases` 里 `safe = future.handle((ignored, err) -> Done.done())` 的细节：即使前一次异步释放失败抛出异常，链条也会正常完成并清理条目，不会把后续所有获取永久阻塞死。

---

## 五、ClusterSingletonProxy：追踪最老节点、代次探测与消息缓冲

业务代码很少直接向 `ClusterSingletonManager` 发消息，而是通过部署在各个节点（包括不托管单例的节点）上的 [ClusterSingletonProxy.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonProxy.java) 访问单例。它的职责非常纯粹，只有三件事：

1. **订阅成员视图，维护同款 `membersByAge`**：
   Proxy 同样订阅 `MemberEvent`（使用 `InitialStateAsSnapshot`）。只要 `membersByAge.first()` 发生变化，立即置 `singleton = null` 并启动探测。自身收到 `MemberRemoved` 时主动停止自己。
2. **用递增 `identifyId` 屏蔽过期探测回包**：
   ```java
   private void identify() {
       identifyId++;
       sendIdentify();
       if (identifyTimer == null) {
           identifyTimer = getContext().system().scheduler().scheduleWithFixedDelay(
                   settings.singletonIdentificationInterval(),
                   settings.singletonIdentificationInterval(),
                   getSelf(), IdentifyTick.INSTANCE, getContext().dispatcher(), getSelf());
       }
   }
   ```
   `sendIdentify()` 通过 `RootActorPath(oldestAddr)` 逐段拼接 `singletonManagerPath` 和 `settings.singletonName()`，向该 `ActorSelection` 发送 `new Identify(identifyId)`。收到 `ActorIdentity` 时，只有 `id.getActorRef().isPresent() && id.correlationId() instanceof Long cid && cid == identifyId` 才会接纳该引用、执行 `watch(singleton)`、取消定时器并调用 `flushBuffer()`。这样一来，就算上一个最老节点的迟到 `ActorIdentity` 在切换后才抵达，也会因为 `cid != identifyId` 被静默忽略。
3. **有限容量环形丢旧的消息缓冲**：
   当 `singleton == null`（交接期或尚未探测到新单例）时，入站业务消息会被追加到 `Deque<BufferedMessage> buffer`（默认容量 `tapio.cluster.singleton-proxy.buffer-size = 1000`，[ClusterSingletonProxySettings.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonProxySettings.java) 校验范围 `[0, 10000]`）。当缓冲区满时，**`buffer.removeFirst()` 丢弃最老消息**，保留最新消息；一旦探测成功，`flushBuffer()` 严格按 FIFO 顺序连同原始 `sender` 一并转发给新单例。

> [!WARNING]
> 在交接过渡期内，如果旧单例刚停止（Proxy 还没来得及收到新 `MemberUp` 或 `Terminated`），发往旧引用的消息仍可能落入死信；而在缓冲区满时，最老的业务消息会被直接丢弃而不进死信。因此业务协议若要求“至少一次”，仍需结合客户端重试或幂等设计。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [ClusterSingletonManager.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManager.java) | `cluster-tools/src/main/scala/org/apache/pekko/cluster/singleton/ClusterSingletonManager.scala` | 合并为纯 Java 单一 API，`AbstractLoggingActor` 显式维护 9 态 `State` 枚举；已对齐 `ACQUIRING_LEASE`、`leaseAcquireAttempt` 代次隔离、`TakeOverFromMe`、`DelayedMemberRemoved`、`SelfExiting`、`Internal.TerminationMessages` 与 `InternalDispatcherId` + `Deploy.local` |
| [ClusterSingletonProxy.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonProxy.java) | `cluster-tools/src/main/scala/org/apache/pekko/cluster/singleton/ClusterSingletonProxy.scala` | 使用 `RootActorPath`、`InitialStateAsSnapshot`、递增 `identifyId` 与 `ArrayDeque` FIFO 缓冲；已知差异：Proxy 中 `track`/`untrack` 未额外重复 `dataCenter` 过滤（仅 `onSnapshot` 过滤），单 DC 部署等价 |
| [ClusterSingletonManagerSettings.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManagerSettings.java) | 同上（伴生设置类） | 实现 `NoSerializationVerificationNeeded`；为兼容既有调用方保留 `withLeaseUsageSettings` 方法名 |
| [ClusterSingletonProxySettings.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonProxySettings.java) | 同上（伴生设置类） | 校验 `bufferSize` 位于 `[0, 10000]`，实现 `NoSerializationVerificationNeeded` |
| [PendingLeaseReleases.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/PendingLeaseReleases.java) | `ClusterSingletonManager.scala` 内部扩展 | 拆分为独立 `@InternalApi` 包级扩展类，通过 `LeaseInstance` 引用身份比较与 `ConcurrentHashMap.compute` 串行化释放链 |
| [ClusterSingletonManagerIsStuck.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/ClusterSingletonManagerIsStuck.java) | `ClusterSingletonManager.scala` 顶层异常 | 继承 `TapioException` 并拆分为独立顶层 Java 类 |
| [ClusterSingletonMessageSerializer.java](../../../tapio-cluster-tools/src/main/java/io/github/espen7/tapio/cluster/singleton/protobuf/ClusterSingletonMessageSerializer.java) | `cluster-tools/.../protobuf/ClusterSingletonMessageSerializer.scala` | 4 条交接消息采用 `"A"/"B"/"C"/"D"` manifest + 空字节数组编解码，注册 id `14` |

> [!NOTE]
> 对齐 `reference.conf`（[reference.conf](../../../tapio-cluster-tools/src/main/resources/reference.conf)）：默认 `singleton-name = "singleton"`、`hand-over-retry-interval = 1s`、`min-number-of-hand-over-retries = 15`、`lease-retry-interval = 5s`、`singleton-identification-interval = 1s`、`buffer-size = 1000`。

---

## 读完源码的实战直觉与避坑指南

1. **单例 Actor 自己崩了，Manager 不会帮你重启**：`onTerminated` 在 `OLDEST` 状态下只清空引用。生产级单例几乎总应该在外部再包一层 `BackoffSupervisor`（同时注意配合 `withFinalStopMessage` 区分正常交接与异常崩溃）。
2. **`terminationMessage` 必须能触发真正的 `stop(self)`**：在 `HANDING_OVER` 阶段，旧节点必须等单例彻底 `Terminated` 才发出 `HandOverDone`。如果你的单例忽略了 `terminationMessage`（或正在同步阻塞），新节点将在 `removalMargin` + 重试耗尽后抛 `ClusterSingletonManagerIsStuck`。
3. **跨节点高频业务流量别压在单个单例上**：Proxy 会把所有发往单例的消息经由同一条远程通道汇聚到最老节点（往往也是集群最老的那一台）。Cluster Singleton 适合做**控制面协调者**（如分片协调器、全局低频定时器），数据面热路径应当交给第 13 篇的 CRDT 或第 14 篇的 Cluster Sharding。
4. **开启 `use-lease` 时务必理解它保护的是“跨分区双活”，而不是缩短切换时间**：租约释放若慢，新节点会老老实实等 `PendingLeaseReleases` 或外部租约 TTL 过期；这正是用可用性换取唯一性的标准取舍。

---

下一篇我们暂时告别“单点权威”的思路，走向完全对称、无中心节点的另一极：[13 · Distributed Data：无中心 CRDT 状态复制与 Delta 增量传播](13-distributed-data-crdt.md)，看 Tapio 如何用 `ORSet`、`LWWRegister` 与两阶段 Gossip 撑起高可用的最终一致状态层。

[返回总目录](README.md) | [上一篇：11 · Cluster 核心（下）](11-cluster-split-brain-resolver.md) | [下一篇：13 · Distributed Data](13-distributed-data-crdt.md)
