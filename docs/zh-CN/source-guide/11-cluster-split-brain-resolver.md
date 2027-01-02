[返回总目录](README.md) | [上一篇：10 · Cluster 核心（上）](10-cluster-gossip-and-membership.md) | [下一篇：12 · Cluster Singleton](12-cluster-singleton.md)

# 11 · Cluster 核心（下）：网络分区、间接触达与 Split Brain Resolver

上一篇我们看到，Cluster 的 Leader 只有在 `convergence()` 为 `true` 时才会推进成员变更。这意味着**哪怕只失联一个节点，只要没人把它标记为 `Down`，整个集群就会永远停滞——新节点无法变 `Up`，旧节点无法完成 `Exiting`，Cluster Singleton 和 Sharding 也不敢随意迁移**。而如果两半网络都自作主张把对方 `Down` 掉，又会酿成灾难性的“双主脑裂（Split Brain）”。

Split Brain Resolver（简称 **SBR**）就是专门在“活性（Liveness）”与“安全性（Safety）”之间做确定性仲裁的组件。

## 带着问题读源码

1. **在没有全局协调器的前提下，被切断的两个分区彼此看不见对方，SBR 如何保证“两边各自独立运行同一套代码，最终却能达成一边存活、另一边集体自毁的互补裁决”？**
2. **比一刀切二分更棘手的是“非对称分区（间接触达，IndirectlyConnected）”：比如 A 能连 B、B 能连 C，但 A 连不上 C。`DowningStrategy` 怎么识别并切除病灶？**
3. **五种内置策略（`KeepMajority`、`StaticQuorum`、`KeepOldest`、`DownAllNodes`、`LeaseMajority`）各自在什么边界条件下会“全员自毁（`DOWN_ALL`）”？`LeaseMajority` 又为什么需要 `ReleaseLeaseCondition`？**

---

## 一、SplitBrainResolver 主状态机：`stable-after`、不稳定保护与自杀顺序

配置 `tapio.cluster.downing-provider-class = "io.github.espen7.tapio.cluster.sbr.SplitBrainResolverProvider"` 后，`ClusterCoreDaemon` 会在 `preStart()` 中拉起 [SplitBrainResolver.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/SplitBrainResolver.java) 作为 `downingProvider` 子 Actor。

### 1.1 事件订阅与 `stable-after` 冷静期

`SplitBrainResolver` 继承自 `AbstractActorWithStash`，在 `preStart()` 中做三件事：

1. 用 **`InitialStateAsEvents`** 模式订阅 `ClusterDomainEvent.class`（确保即使启动较晚，也会通过逐条事件补齐 `selfMemberAdded`、`members`、`unreachable` 和 `leader` 状态）；
2. 订阅 `EventStream` 上的 `ThisActorSystemQuarantinedEvent`（只要本节点已经被某对端硬隔离且 `selfMemberAdded` 为真，立刻 `cluster.down(self)` 及时止损）；
3. 启动每秒一次的 `Tick` 定时器。

每次收到 `UnreachableMember`、`ReachableMember`、`MemberUp`、`MemberExited`、`MemberDowned` 时，都会调用 `resetStableDeadline()` 把冷静期往后推 **`stable-after`**（默认 `20s`）。这么做有两个意义：
- 过滤短暂网络抖动与 JVM GC 停顿；
- 尽量等分区两边的可达性视图稳定下来，再在同一套对称事实基础上做裁决。

### 1.2 `down-all-when-unstable`：防抖动死锁开关

如果网络处于“半死不活、隔几秒通断一次”的癫痫状态，`stableDeadlineNanos` 会被不断重置，SBR 永远下不了手！为此 [SplitBrainResolverSettings.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/SplitBrainResolverSettings.java) 解析了 `down-all-when-unstable`：

- 默认 `"on"` 时，取 `max(3s, stable-after * 3 / 4)`（默认 `stable-after = 20s` 对应 `15s`）；
- 从**第一次**不可达变更（`firstReachabilityChangeNanos`）开始计时，一旦持续不稳定时间超过 `stable-after + down-all-when-unstable`（默认 `35s`）且 `unreachable` 仍非空，SBR 会直接放弃精细裁决，**下线全部存活节点**（`downMembersSelfLast`），彻底打破震荡僵局。

### 1.3 Leader-Only 裁决与“本节点置后 Down”

在 `onTick()` 中，真正触发 `decide()` 必须满足 `isResponsible()`：

```java
// 摘自 SplitBrainResolver.java
private boolean isResponsible() {
    return selfMemberAdded && leader != null && leader.equals(selfUniqueAddress.address());
}
```

也就是说**每个分区内只有该分区的 Leader 才有权发号施令**，避免同一分区内所有节点重复狂发 `Down`。而当裁决结果包含本节点自己时，`downMembersSelfLast(List<Member> toDown)` 严格把 **`selfAddr` 放到循环最后执行**——确保先把本分区内的其他同伴节点全部标记 `Down`，最后才轮到自己，避免自己提前关机导致同分区里剩下几个“没收到 Down 通知的孤儿节点”继续对外服务！

```mermaid
flowchart TD
    EV["Unreachable / Reachable / MemberUp / MemberExited"] --> RST["重置 stableDeadline = now + stableAfter"]
    TICK["每秒 Tick"] --> RL["checkReleaseLeaseByTime()"]
    TICK --> RESP{"isResponsible() 且 unreachable 非空?"}
    RESP -- "否" --> DONE["跳过"]
    RESP -- "是" --> UNST{"不稳定时长 >= stableAfter + downAllWhenUnstable?"}
    UNST -- "是" --> DA["downMembersSelfLast(全部非 Down/Exiting)"]
    UNST -- "否" --> ST{"now >= stableDeadline?"}
    ST -- "是" --> DEC["decide() → 委托 DowningStrategy / LeaseMajority"]
    DEC --> DM["downMembersSelfLast(目标节点列表)"]
```

---

## 二、五大裁决策略源码拆解与对比

所有策略都继承自 [DowningStrategy.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/DowningStrategy.java)。在调用具体子类的 `decide(...)` 前，基类 `decideAndSelect` 会先筛出三组集合：
- `downable`：所有非 `Down`、非 `Exiting` 的成员（注意 `Joining`/`WeaklyUp` 也在内，**它们会被跟随所在分区一起 Down 掉**）；
- `eligible`：在 `downable` 基础上，排除 `Joining`/`WeaklyUp` 并按配置的 `role`（若有）过滤后的“有投票权成员”；
- `reachableEligible` 与 `unreachableEligible`：本侧与对侧的有投票权成员。

| 策略名 | 源码类 | 裁决规则 | 平局/边界与全灭（`DOWN_ALL`）条件 | 适用场景 |
| --- | --- | --- | --- | --- |
| `keep-majority` | [KeepMajority.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/KeepMajority.java) | 保留 `eligible` 数量多的一侧 | 相等时**保留包含最小地址（`Member.ORDERING`）的一侧**；`eligible` 为空或并发成员变更边界冲突时返回 `DOWN_ALL` | 动态弹性扩缩容集群（默认推荐） |
| `static-quorum` | [StaticQuorum.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/StaticQuorum.java) | 本侧 `reachableEligible.size() >= quorum-size` 存活，否则本侧自毁 | `eligible.size() > quorumSize * 2 - 1` 时**直接返回 `DOWN_ALL`**（防两侧同时满足法定人数！） | 节点数固定的核心有状态集群 |
| `keep-oldest` | [KeepOldest.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/KeepOldest.java) | 保留包含最老节点（最小 `upNumber`，同号按地址）的一侧 | `down-if-alone = on` 时，若最老节点孤身一人（`1` vs `>= 2`），则**牺牲最老节点、保留其余多数节点**（2 节点对分时仍保留最老节点） | 依赖 Cluster Singleton 的集群 |
| `down-all` | [DownAllNodes.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/DownAllNodes.java) | 只要出现稳定不可达，无条件返回 `DOWN_ALL` | 永远全员下线，交由 K8s 等外部编排器重建 | 宁停勿裂的强安全批处理集群 |
| `lease-majority` | [LeaseMajority.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/LeaseMajority.java) | 靠外部分布式租约（`Lease` SPI）仲裁，拿到租约一侧存活 | 少数派等待 `acquire-lease-delay-for-minority`（默认 `2s`）再抢锁，让多数派优先赢锁 | 极端对称分区或需强外部仲裁场景 |

### 2.1 `KeepMajority` 与 `KeepOldest` 的并发成员变更边界防御

这里隐藏着一个极其精妙的防脑裂细节：假设网络切断的瞬间，一个 `Joining` 节点在 A 侧眼里还是 `Joining`（不计票），在 B 侧眼里却刚刚变成 `Up`（计票）；或者一个 `Leaving` 节点在 A 侧是 `Leaving`（计票），在 B 侧却刚刚变成 `Exiting`（不计票）！

如果只看当前视角，两边可能各自算自己赢了！因此 `DowningStrategy.decideAndSelect` 在 `KeepMajority` 或 `KeepOldest` 得出 `DOWN_UNREACHABLE`（即“我要保留自己、杀掉对方”）之前，还会调用 `decideMembershipChangeEdgeCase(members, unreachable)` 做**最坏假设复算**：

```java
// 摘自 KeepMajority.java
boolean isJoining = m.status() == MemberStatus.Joining || m.status() == MemberStatus.WeaklyUp;
boolean isLeaving = m.status() == MemberStatus.Leaving;
if (!isJoining && !isLeaving) {
    ms.add(m);
    if (!unreachable.contains(m)) {
        thisSide.add(m);
    }
}
if (unreachable.contains(m)) {
    otherSide.add(m);
}
```

逐行品味这 10 行代码：
- 对侧所有 `Joining`/`WeaklyUp` 即使还没进 `ms` 主计数，也会被算进 `otherSide`（假设它们在对侧已经变成 `Up`）；
- 本侧所有 `Leaving` 直接被排除出 `thisSide`（假设它们随时可能进入 `Exiting` 不再计票）；
- 如果在这个最坏假设下，`decideMembershipChangeEdgeCase` 不再返回 `DOWN_UNREACHABLE`，外层 `decideAndSelect` 立刻将裁决升级为 **`Decision.DOWN_ALL`**，宁可双停也绝不冒险双活！

### 2.2 `KeepOldest` 与 `StaticQuorum` 的关键分支

再看另两个常被误配的策略源码细节：

1. **`KeepOldest.oldestDecision(...)`**：
   ```java
   // 摘自 KeepOldest.java
   private Decision oldestDecision(boolean oldestReachable, int thisSide, int otherSide) {
       if (oldestReachable) {
           if (downIfAlone && thisSide == 1 && otherSide >= 2) {
               return Decision.DOWN_REACHABLE;
           }
           return Decision.DOWN_UNREACHABLE;
       }
       if (downIfAlone && otherSide == 1 && thisSide >= 2) {
           return Decision.DOWN_UNREACHABLE;
       }
       return Decision.DOWN_REACHABLE;
   }
   ```
   注意条件 `otherSide >= 2` / `thisSide >= 2`：当集群只有 **2 个节点**对分（`1 vs 1`）时，即使 `down-if-alone = on`，`otherSide >= 2` 也不成立，所以最老节点依然存活、年轻节点自毁；只有当集群至少 3 个节点且最老节点落单（`1 vs >= 2`）时，才会触发“牺牲最老节点、保住其余多数节点”。此外在并发边界复算 `decideMembershipChangeEdgeCase` 中，若开启 `downIfAlone`，对侧 `Joining`/`WeaklyUp` 也会计入 `otherSide`，避免“最老节点误以为自己孤身一人、或者其余节点误以为自己满足 >= 2”。

2. **`StaticQuorum.isTooManyMembers(...)`**：
   ```java
   // 摘自 StaticQuorum.java
   public boolean isTooManyMembers(int eligibleSize) {
       return eligibleSize > size * 2 - 1;
   }
   ```
   假设 `quorum-size = 3`，允许的最大有投票权节点数就是 `3 * 2 - 1 = 5`。一旦你把集群扩到 6 台，极端情况下会劈出 `3 vs 3` 两个都满足 `>= 3` 的分区！因此 `StaticQuorum` 在扩容时就会在 `SplitBrainResolver.onMemberChanged` 打出 warning，且在分区发生时**直接返回 `DOWN_ALL`** 防止双主。

### 2.3 `LeaseMajority` 与 `ReleaseLeaseCondition` 状态机

不同于另外四种纯内存计算策略，`LeaseMajority` 需要跨异步 IO 抢占外部租约（默认 lease 名 `<systemName>-tapio-sbr`）。查看 [SplitBrainResolver.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/SplitBrainResolver.java) 的异步流程：

1. 若本机**已经持有租约**（`lease.checkLease()` 为真），直接 `downMembersSelfLast(unreachable)`。
2. 否则判断是否处于少数派（`lm.isInMinority(members, unreachable)`，平局时不含最小地址一侧视为少数派）：若是且配置了 `acquire-lease-delay-for-minority`（默认 `2s`），延迟后再发起 `AcquireLease`；多数派立即抢锁。
3. 调用 `lease.acquire()` 期间，Actor **`become(waitingForLease())` 并把无关事件全部 `stash()`**，防止等待锁期间成员视图变更扰乱回调裁决；收到 `AcquireLeaseResult` 后再 `unstashAll()` 回到主行为。
4. 抢锁失败的一侧，毫不犹豫地 `downMembersSelfLast` 下线本侧全部存活节点！
5. **什么时候释放租约？** 用密封接口 `ReleaseLeaseCondition` 严格把控：
   - 刚 Down 完节点后进入 `WhenMembersRemoved(downedUas)`，**只有等被 Down 的节点全部收到 `MemberRemoved` 事件**（确认对端已彻底踢出集群）才允许转入 `WhenTimeElapsed(now + releaseAfter)`（默认再等 `40s`）；
   - 到期后 `onTick()` 异步调用 `lease.release()`，释放成功回到 `NoLease.INSTANCE`。

```mermaid
stateDiagram-v2
    [*] --> NoLease
    NoLease --> WhenMembersRemoved: 持锁或抢锁成功 Down 目标节点
    NoLease --> WhenTimeElapsed: downedUas 为空
    WhenMembersRemoved --> WhenMembersRemoved: 部分目标 MemberRemoved
    WhenMembersRemoved --> WhenTimeElapsed: 所有目标均已 MemberRemoved (+ releaseAfter)
    WhenTimeElapsed --> NoLease: 到期且 lease.release() 成功
```

---

## 三、间接触达（`IndirectlyConnected`）：处理非对称网络分区

真实的云厂商网络故障往往不是干净利落的“两半断开”，而是出现局部丢包或安全组误配导致的**三角失联**：A↔B 正常、B↔C 正常，但 A↔C 不通。在 Gossip 的 `Reachability` 表里，就会出现“A 报告 C 不可达，同时 C 报告 A 不可达，而 B 看两边都可达”。

如果不做特殊处理，单纯靠 `unreachable` 集合做裁决会得出完全矛盾的结论。[DowningStrategy.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/DowningStrategy.java) 用两个极其简洁的集合判断识别出所有 `indirectlyConnected()` 节点：

1. **`indirectlyConnectedFromIntersectionOfObserversAndSubjects()`**：把 `Reachability`（仅含 `Unreachable`/`Terminated` 记录）里所有 `observer` 集合与 `subject` 集合求**交集**。如果一个节点既是“怀疑别人的观察者”，又是“被别人怀疑的对象”，说明它正处于错综复杂的非对称失联环中！
2. **`indirectlyConnectedFromSeenCurrentGossip()`**：如果一条不可达记录的 `subject` 居然还在当前 `seenBy` 集合里（说明它明明收到了我或第三方刚发出的最新 Gossip），那 `observer` 和 `subject` 之间必然至少存在一条间接通路，双双加入 `indirectlyConnected`。

```mermaid
flowchart LR
    A["节点 A (observer + subject)"]
    B["节点 B (中间健康节点)"]
    C["节点 C (observer + subject)"]

    A <-->|"正常"| B
    B <-->|"正常"| C
    A -. "Unreachable (单边或双向)" .-> C
```

一旦检测到 `indirect` 非空：

```java
// 摘自 DowningStrategy.java
Set<UniqueAddress> indirect = indirectlyConnected();
Decision decision;
if (!(this instanceof LeaseMajority) && !indirect.isEmpty()) {
    decision = Decision.DOWN_INDIRECTLY_CONNECTED;
} else {
    decision = decide(eligible, reachableEligible, unreachableEligible);
    if (decision == Decision.DOWN_UNREACHABLE && (this instanceof KeepMajority || this instanceof KeepOldest)) {
        Decision edgeDecision = decideMembershipChangeEdgeCase(members, unreachable);
        if (edgeDecision != Decision.DOWN_UNREACHABLE) {
            decision = Decision.DOWN_ALL;
        }
    }
    if (!indirect.isEmpty() && decision == Decision.DOWN_UNREACHABLE) {
        decision = Decision.DOWN_INDIRECTLY_CONNECTED;
    } else if (!indirect.isEmpty() && decision == Decision.DOWN_REACHABLE) {
        decision = Decision.REVERSE_DOWN_INDIRECTLY_CONNECTED;
    }
}
```

- **非 `LeaseMajority` 策略**直接进入 `Decision.DOWN_INDIRECTLY_CONNECTED`：先切除所有 `indirect` 节点；然后调用 `additionalNodesToDownWhenIndirectlyConnected(...)` **暂时剔除 `indirect` 相关的不可达边，递归重跑一次策略裁决**——如果剔除病灶后剩下干净的分区（例如还剩一个孤立节点 D 彻底失联），就把需要连带 Down 的节点一并算出；如果剔除后仍有新的间接触达环，则保守返回全部 `downable`（`DOWN_ALL`）。注意它用 `try { ... } finally { this.reachability = originalReachability; }` 确保递归试算不会污染原始可达性快照。
- **`LeaseMajority` 策略**先运行 `decide(...)`：如果持锁赢家是 `DOWN_UNREACHABLE`，同样转成 `DOWN_INDIRECTLY_CONNECTED`（剔除病灶节点并保留健康桥接方）；如果输了需要自毁（`DOWN_REACHABLE`），则转成 `REVERSE_DOWN_INDIRECTLY_CONNECTED`（把 `indirect` 节点与本侧可达节点一并 Down 掉）。

> [!WARNING]
> **注意 `SplitBrainResolverProvider.downRemovalMargin()` 的默认联动**：在 [SplitBrainResolverProvider.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/SplitBrainResolverProvider.java) 中，如果 `tapio.cluster.down-removal-margin` 未配置（为 `off`/0），它会**自动回退为 `stable-after` 的时长**。这意味着上层 `ClusterSingletonManager` 和 `ShardCoordinator` 会额外等待一段与 `stable-after` 相当的安全边际，确保旧分区确实已经完成自毁，才会接管单例或重新分配分片。

---

## 四、`ClusterRemoteWatcher` 与 `CoordinatedShutdownLeave`

最后补上集群闭环的两块拼图：

### 4.1 `ClusterRemoteWatcher`：把集群成员生命周期接入 DeathWatch

上一篇提到，非集群模式下的 `RemoteWatcher` 是靠独立心跳探测对端并直接 `quarantine` 的。到了集群里，[ClusterRemoteWatcher.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterRemoteWatcher.java) 继承了它并做了两处关键覆盖：

1. `shouldWatch(...)` 永远返回 `true`（集群内允许跨节点 Watch）。
2. 订阅 `ClusterEvent.MemberEvent`：它**在 `MemberRemoved` 时**才采取终极动作——如果 `ev.previousStatus() == MemberStatus.Down`，先调用 `rarp.quarantine(m.address(), Optional.of(m.uniqueAddress().longUid()), ...)` 将已下线节点的旧 UID 硬隔离；然后无论前态是正常离开还是被 Down，统一调用 `publishAddressTerminated(m.address())` 唤醒所有本地 watcher 收到 `Terminated(..., addressTerminated = true)`。

### 4.2 `CoordinatedShutdownLeave`：优雅离开的可靠收尾

当进程收到 `SIGTERM` 或调用 `ActorSystem.terminate()` 时，`ClusterDaemon` 注册的 `PhaseClusterLeave` 任务会启动一个一次性的 [CoordinatedShutdownLeave.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/CoordinatedShutdownLeave.java) 子 Actor：

```java
// 摘自 CoordinatedShutdownLeave.java
if (self == null
        || self.status() == MemberStatus.Leaving
        || self.status() == MemberStatus.Exiting
        || self.status() == MemberStatus.Down) {
    done(replyTo);
} else {
    cluster.leave(cluster.selfAddress());
}
```

这套 `#4533` 后的收尾逻辑非常健壮：如果初始 `CurrentClusterState` 快照里已经找不到自己（`self == null`），或者已经处于 `Leaving`/`Exiting`/`Down`，立即 `done(replyTo)` 结束；如果还是 `Up`（比如之前的 `leave` 消息丢失或晚于初始化），再重发一次 `cluster.leave(...)`；即使意外被 `stop`，`postStop()` 也会补发 `Done.done()`，绝不让关闭阶段永久挂死。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [SplitBrainResolver.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/SplitBrainResolver.java) | `cluster/.../cluster/sbr/SplitBrainResolver.scala` | `AbstractActorWithStash` + `ReleaseLeaseCondition` 密封接口；对齐 leader-only 裁决、`down-all-when-unstable`、本节点置后 Down 顺序及 `ThisActorSystemQuarantinedEvent` 自停 |
| [SplitBrainResolverProvider.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/SplitBrainResolverProvider.java) | `cluster/.../cluster/sbr/SplitBrainResolverProvider.scala` | `downRemovalMargin()` 优先读取 `tapio.cluster.down-removal-margin`，为 0 时回退至 `stable-after` |
| [SplitBrainResolverSettings.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/SplitBrainResolverSettings.java) | `cluster/.../cluster/sbr/SplitBrainResolverSettings.scala` | 解析 5 种策略与 `down-all-when-unstable`（默认 `max(3s, stable-after * 3/4)`） |
| [DowningStrategy.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/DowningStrategy.java) | `cluster/.../cluster/sbr/DowningStrategy.scala` | 保留 `indirectlyConnected` 双集合检测、递归 `additionalNodesToDownWhenIndirectlyConnected` 及并发变更边界复算 |
| [KeepMajority.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/KeepMajority.java) | `cluster/.../cluster/sbr/DowningStrategy.scala`（`KeepMajority`） | 拆分顶层类；平局按 `Member.ORDERING` 最小地址打破 |
| [StaticQuorum.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/StaticQuorum.java) | `cluster/.../cluster/sbr/DowningStrategy.scala`（`StaticQuorum`） | 节点数超过 `quorumSize * 2 - 1` 时返回 `DOWN_ALL` |
| [KeepOldest.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/KeepOldest.java) | `cluster/.../cluster/sbr/DowningStrategy.scala`（`KeepOldest`） | 保留 `downIfAlone` 在 2 节点与 `1 vs >= 2` 场景的语义差异 |
| [DownAllNodes.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/DownAllNodes.java) | `cluster/.../cluster/sbr/DowningStrategy.scala`（`DownAllNodes`） | 无条件返回 `DOWN_ALL` |
| [LeaseMajority.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/sbr/LeaseMajority.java) | `cluster/.../cluster/sbr/DowningStrategy.scala`（`LeaseMajority`） | 对接 `tapio-coordination` `Lease` SPI；具体第三方后端（如 Kubernetes Lease）需由应用自行实现提供 |
| [ClusterRemoteWatcher.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterRemoteWatcher.java) | `cluster/.../cluster/ClusterRemoteWatcher.scala` | 继承 `RemoteWatcher` 并在 `MemberRemoved`（`Down`）时执行 UID 隔离与 `AddressTerminated` 发布 |
| [CoordinatedShutdownLeave.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/CoordinatedShutdownLeave.java) | `cluster/.../cluster/CoordinatedShutdownLeave.scala` | 对齐 `#4533` 成员缺失完成、重发 `leave` 与 `postStop` 兜底 |

> [!NOTE]
> **范围边界说明**：Tapio 已完整移植 SBR 五大策略、间接触达检测与 `Lease` SPI 接入，但**未移植 Multi-DC 跨数据中心 SBR 感知**（`unreachableDataCenters`）、**未提供具体 Kubernetes Lease 后端**，且协议编解码层沿用零 `protoc` 依赖的手写 `CodedInputStream`/`CodedOutputStream`。

---

## 读完源码的实战直觉与避坑指南

1. **用 `StaticQuorum` 扩容超过 `2 * quorumSize - 1` 是定时炸弹**：源码里的 `isTooManyMembers` 会在你扩容时打告警，并且一旦真的发生网络分区会**直接触发 `DOWN_ALL` 全集群自毁**！需要频繁弹性扩缩容的场景请优先用 `keep-majority` 或 `lease-majority`。
2. **`KeepOldest` 记得仔细核对 `down-if-alone`**：默认 `down-if-alone = on` 可以防止“唯一老节点网络故障孤立时，反而把另外 4 个健康业务节点全杀掉”的悲剧；但如果是双节点部署（`1 vs 1`），`otherSide >= 2` 不成立，此时依然会保留最老节点。
3. **调小 `stable-after` 前先算清 `PhiAccrualFailureDetector` 的时间窗**：`stable-after` 应明显大于应用最长 GC STW 与瞬时网络闪断恢复时间。否则 GC 刚恢复，SBR 已经把节点 `Down` 掉甚至隔离了。
4. **不要在生产留空 `downing-provider-class`**：默认配置 `downing-provider-class = ""` 意味着没有任何自动脑裂裁决，必须人工干预。只要业务依赖 `ClusterSingleton` 或 `ClusterSharding`，就必须显式启用 `SplitBrainResolverProvider` 并选定合适的策略。

---

至此，我们已经完整走通了 `tapio-remote` 与 `tapio-cluster` 的分布式底座：两台机器如何建链握手、可靠传输系统消息、概率检测故障、通过 Gossip 收敛成员环，并在网络分区时由 SBR 做出确定性裁决。有了“随时可能失联、最终收敛一致”的可靠成员视图，下一篇我们将站在这个地基之上，看看上层组件 **`ClusterSingleton`** 如何在全集群里严格保证“同一时刻最多只有一个单例实例运行”，以及如何优雅交接。

[返回总目录](README.md) | [上一篇：10 · Cluster 核心（上）](10-cluster-gossip-and-membership.md) | [下一篇：12 · Cluster Singleton](12-cluster-singleton.md)
