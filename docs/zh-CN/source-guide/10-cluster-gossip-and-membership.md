[返回总目录](README.md) | [上一篇：09 · Classic Remoting（下）](09-remoting-endpoint-and-failure-detection.md) | [下一篇：11 · Cluster 核心（下）](11-cluster-split-brain-resolver.md)

# 10 · Cluster 核心（上）：成员状态机、向量时钟与 Gossip 收敛引擎

很多刚接触 Apache Pekko Cluster（或 Tapio）的工程师都会提出同一个疑问：**“做集群成员管理，为什么它没有上 Raft 或 Paxos 强一致选主，而是选择了一套看似‘松散’的 Gossip + 向量时钟？”** 答案藏在它的目标里——Cluster 追求的是**无中心、高可用、弱网络下持续推进的最终一致成员视图**，再通过“收敛门控（convergence）”与“确定性排序（leaderOf）”在视图一致的瞬间履行管理职责。

## 带着问题读源码

1. **Cluster 没有 Raft 日志复制，那谁负责把 `Joining` 推进成 `Up`、把 `Leaving` 推进成 `Exiting`？为什么不会出现两个节点同时误以为自己是 Leader 而乱改数据？**
2. **两个节点并发修改了各自的成员状态或可达性记录，甚至一个节点刚被裁剪移除、另一个节点还留着旧版本——`VectorClock` 与 `Gossip.merge` 怎么解决冲突与裁剪碰撞（`#4618`）？**
3. **如果有 500 个节点，全网两两发心跳和随机发全量 Gossip 肯定会把带宽打爆。`ClusterHeartbeatSender` 的探测环与 `GossipTargetSelector` 的加速策略是如何把开销压下来的？**

---

## 一、监督树拆分与延迟启动：从 `ClusterActorRefProvider` 到 `ClusterCoreDaemon`

当配置 `tapio.actor.provider = cluster` 时，`ActorSystemImpl` 会实例化 [ClusterActorRefProvider.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterActorRefProvider.java)。它继承自 `RemoteActorRefProvider`，只覆写了两件事：

1. `init(sys)` 在 Remoting 初始化完毕后立即调用 `Cluster.INSTANCE.get(sys)` 激活集群扩展；
2. `createRemoteWatcher(...)` 把默认的 `RemoteWatcher` 替换成集群版的 [ClusterRemoteWatcher.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterRemoteWatcher.java)（下一篇详述）。

随后 [Cluster.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/Cluster.java) 扩展构建出清晰的三层监督树：

```mermaid
flowchart TD
    SYS["/system"]
    CD["ClusterDaemon (/system/cluster)"]
    HR["ClusterHeartbeatReceiver (heartbeatReceiver)"]
    CCS["ClusterCoreSupervisor (/system/cluster/core)"]
    PUB["ClusterDomainEventPublisher (publisher)"]
    CCD["ClusterCoreDaemon (/system/cluster/core/daemon)"]
    HBS["ClusterHeartbeatSender (heartbeatSender)"]
    SNP["FirstSeedNodeProcess / JoinSeedNodeProcess"]
    DP["DowningProvider 子 Actor (downingProvider)"]

    SYS --> CD
    CD --> HR
    CD --> CCS
    CCS --> PUB
    CCS --> CCD
    CCD --> HBS
    CCD --> SNP
    CCD --> DP
```

这套分层体现了极强的故障隔离与职责内聚：

- **[ClusterDaemon.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterDaemon.java)**：挂载 `CoordinatedShutdown` 的 `PhaseClusterLeave`（委托临时子 Actor `CoordinatedShutdownLeave` 执行）与 `PhaseClusterShutdown`（等待 `clusterShutdown` promise 完成）。同时承接 `registerOnMemberUp` / `registerOnMemberRemoved` 一次性监听器（创建 `OnMemberStatusChangedListener`）。
- **[ClusterCoreSupervisor.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterCoreSupervisor.java)**：它的 `supervisorStrategy()` 非常干脆——无论是 `ClusterCoreDaemon` 还是 `ClusterDomainEventPublisher` 崩溃，一律给自身发 `PoisonPill` 并在 `postStop()` 中调用 `cluster.shutdown()`，绝不让集群核心在脏内存状态下带病重启。
- **[ClusterDomainEventPublisher.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterDomainEventPublisher.java)**：专门负责把前后两份 `MembershipState` 之间的 diff 转成领域事件（`MemberUp`、`UnreachableMember`、`LeaderChanged` 等）发布到 `EventStream`，并且支持 `InitialStateAsSnapshot` 与 `InitialStateAsEvents` 两种订阅回放模式。
- **[ClusterReadView.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterReadView.java)**：持有 `volatile` 的 `latestGossip`、`state` 和 `selfMember`，让业务线程调用 `cluster.state()` / `cluster.selfMember()` 时完全无锁、零邮箱排队。

> [!NOTE]
> `ClusterCoreDaemon` 和 `ClusterHeartbeatReceiver` 都是**延迟创建**的：直到 `Cluster` 构造函数向 `clusterDaemons` 发起 `Patterns.ask(GetClusterCoreRef)` 时，才会逐级 `createChildren()`，并把核心 Actor 绑定到独立的 `tapio.cluster.default-cluster-dispatcher`（避免业务线程池阻塞拖垮集群心跳与 Gossip）。

---

## 二、种子节点启动与配置兼容性握手

新节点怎么找到现有集群？秘密就在 `ClusterCoreDaemon.joinSeedNodes(...)` 与三个种子探测 Actor 中。

### 2.1 首种子节点 vs 非首种子节点的非对称启动

- 如果 `seed-nodes` 列表只有一个节点且就是自己，直接 `JoinTo(selfAddress)` 自举成单节点集群。
- 如果本机是 `seed-nodes` 列表的**第一个元素**（`seedNodes.getFirst().equals(selfAddress)`）：启动 [FirstSeedNodeProcess.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/FirstSeedNodeProcess.java)。它会每隔 1 秒向**其他**种子节点发送 `InitJoin`，持续 `seed-node-timeout`（默认 `5s`）。
  - 如果收到任一其他种子节点的 `InitJoinAck`，说明集群已经存在，立刻加入对方集群（防止重启的第一台种子节点误建脑裂孤岛！）；
  - 如果其余所有种子节点都返回 `InitJoinNack`（说明大家都还没初始化），或者超时 `seed-node-timeout` 仍无响应，才自举加入自己。
- 如果本机**不是**第一个种子节点：启动 [JoinSeedNodeProcess.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/JoinSeedNodeProcess.java)。它会周期性向其余种子节点广撒 `InitJoin`，采纳首个返回的 `InitJoinAck`，然后切入静默态 `doneReceive()` 等待超时自毁——**非首种子节点永远不会自举建新集群**，这也是为什么 `seed-nodes` 列表的顺序在全部节点上必须保持一致。

### 2.2 `JoinConfigCompatChecker`：把不兼容配置挡在集群门外

在 `InitJoin` / `InitJoinAck` 握手中，还内置了配置兼容性检查（[JoinConfigCompatChecker.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/JoinConfigCompatChecker.java)）：

1. 发起方只提取 `requiredKeys()` 声明且**不属于 `sensitive-config-paths`**（默认屏蔽 `tapio.cluster.seed-nodes` 与 Netty hostname/port）的配置子集放入 `InitJoin`。
2. 接收方在 `ClusterCoreDaemon.initJoin` 中校验：如果本机已是 `Down`/`Exiting`，直接回 `InitJoinNack`；否则执行所有注册的检查器（默认包含 `JoinConfigCompatCheckCluster`），再把本机对应的非敏感子集通过 `CompatibleConfig` 回传，实现**双向校验**。
3. 若校验返回 `Invalid` 且 `enforce-on-join = on`（默认开启），加入方会立刻停止探测并调用 `CoordinatedShutdown` 以 `IncompatibleConfigurationDetectedReason` 退出，避免异构配置混入集群造成隐蔽事故。

一旦配置校验通过，加入方进入 `tryingToJoin` 并向目标发送 `Join(uniqueAddress, roles, appVersion)`；对方把新成员以 `Joining` 状态写进 `Gossip` 并回复 `Welcome(from, latestGossip)`；加入方收到 `Welcome` 后刷新视图、标记 `seen`、启动 `ClusterHeartbeatSender` 并正式切入 `initialized()` 态。

---

## 三、成员状态机：9 个状态与“谁来推动流转”

打开 [MemberStatus.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/MemberStatus.java) 和 [Member.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/Member.java)，整个集群成员的生命周期由 9 个状态构成：

```mermaid
stateDiagram-v2
    [*] --> Joining: Join / joining()
    Joining --> WeaklyUp: 存在不可达且超 weakly-up-after (7s)
    Joining --> Up: Leader 在 convergence 时推进
    WeaklyUp --> Up: Leader 在 convergence 时推进

    Up --> Leaving: leave(addr)
    Joining --> Leaving: leave(addr)
    WeaklyUp --> Leaving: leave(addr)
    PreparingForShutdown --> Leaving: leave(addr)
    ReadyForShutdown --> Leaving: leave(addr)

    Up --> PreparingForShutdown: prepareForFullClusterShutdown()
    PreparingForShutdown --> ReadyForShutdown: Leader 在 convergence 时推进

    Leaving --> Exiting: Leader 在 convergence 时推进
    Exiting --> Removed: 不可达 或 ExitingConfirmed
    Exiting --> Down: down(addr)

    Joining --> Down: down(addr)
    WeaklyUp --> Down: down(addr)
    Up --> Down: down(addr)
    Leaving --> Down: down(addr)
    PreparingForShutdown --> Down: down(addr)
    ReadyForShutdown --> Down: down(addr)

    Down --> Removed: Leader 在 convergence 时移除
    Removed --> [*]
```

读源码时要特别抓住两个关键设计点：

1. **为什么 `Member.upNumber` 是“年龄”而不是加入时间戳？**
   物理时钟会漂移，而 Leader 在收敛时推进 `Joining`/`WeaklyUp` → `Up` 会分配严格递增的 `upNumber = 1 + youngest.upNumber()`。因此 `Member.AGE_ORDERING` 先比 `upNumber`、再比 `ADDRESS_ORDERING`、最后比 `longUid`——全集群无需时钟同步就能对“谁是最老节点”达成一致。

2. **为什么全集群关闭准备状态 `PreparingForShutdown` / `ReadyForShutdown` 优先级低于 `Leaving`/`Exiting`/`Down`（`#4616`）？**
   看 [Gossip.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/Gossip.java) 的 `statusPriority`：
   `Removed(9) > Down(8) > Exiting(7) > Leaving(6) > ReadyForShutdown(5) > PreparingForShutdown(4) > Up(3) > WeaklyUp(2) > Joining(1)`。
   这样如果一个节点在全集群准备关闭期间已经主动 `Leaving`、`Exiting` 或被 `Down`，它的终止状态不会被 `PreparingForShutdown` 意外覆盖回去。同时 `ClusterCoreDaemon` 通过 `isSelfTerminatingInGossip()` 和 `detectPrepareForShutdown()` 统一驱动整套过渡流程。

---

## 四、VectorClock、Gossip 收敛与裁剪碰撞解决（`#4618`）

### 4.1 `VectorClock` 偏序比较

[VectorClock.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/VectorClock.java) 用节点唯一标识的 MD5 哈希（`Gossip.vclockName(ua)`）作为键，映射到单调递增的 `Long` 计数器。`compareTo` 使用双有序迭代器线性归并，一次扫描判定四种偏序关系之一：

- `Same`：每个键的值完全相等；
- `Before`：本时钟的所有分量都 `<=` 对方，且至少一个严格 `<`；
- `After`：本时钟的所有分量都 `>=` 对方，且至少一个严格 `>`；
- `Concurrent`：互有胜负，必须执行 `merge`！

### 4.2 两阶段 Gossip 同步：`GossipStatus` 与 `GossipEnvelope`

`ClusterCoreDaemon` 不会每一拍都傻傻地把整张成员表发来发去。在 `gossip()` 中：

- 若对方节点已经在 `seenBy` 中（大概率和我视图一致），只发轻量的 `GossipStatus(from, version, seenDigest)`，其中 `seenDigest` 是排序后的 `seen` 地址列表逗号拼接后的 SHA-1 摘要；
- 只有对方没见过当前版本、或者 `receiveGossipStatus` 发现 `seenDigest` 不同或版本是 `Before`/`Concurrent` 时，才回发全量 `GossipEnvelope`。

### 4.3 `Gossip.merge` 与裁剪碰撞修复（`#4618`）

并发修改 Gossip 的合并规则既严谨又克制：

1. **墓碑并集**：`mergedTombstones` 取两边时间戳最大值；所有在墓碑里的节点从 `mergedVersion` 中 `prune` 掉，防止已移除节点复活。
2. **单侧 `Down`/`Exiting` 丢弃**：如果一个成员只在其中一方存在，且状态已经是 `Down` 或 `Exiting`，说明它正在/已经被另一方移除，直接丢弃。
3. **双侧存在**：同状态取较小的 `upNumber`；不同状态按 `statusPriority` 取高优先级状态。
4. **可达性表合并**：[Reachability.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/Reachability.java) 按每个观察者自己的单调版本号 `v1`/`v2` 取高版本行；同版本冲突时通过 `mergeRecords` 按 `Reachable < Unreachable < Terminated` 取更严厉状态，并用 `pruneAllReachable` 清理掉全是 `Reachable` 的冗余观察者记录（`#4619`）。

但分布式系统里有一个非常狡猾的边界 bug（Apache Pekko `#4618`）：**由于 `removeAll` 会裁剪掉已移除节点的向量时钟键，有时两份内容其实不同的 Gossip，合并后的 `VectorClock` 居然和某个输入时钟是 `Same` 或 `Before`！** 看看 [ClusterCoreDaemon.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterCoreDaemon.java) 怎么彻底堵住这个洞：

```java
// 摘自 ClusterCoreDaemon.java (#4618)
private Gossip mergeConflictingGossips(Gossip remoteGossip, Gossip localGossip) {
    Gossip prunedLocal = localGossip;
    for (Member m : localGossip.members()) {
        if (MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(m.status())
                && !remoteGossip.hasMember(m.uniqueAddress())) {
            prunedLocal = prunedLocal.prune(Gossip.vclockName(m.uniqueAddress()));
        }
    }
    Gossip prunedRemote = remoteGossip;
    for (Member m : remoteGossip.members()) {
        if (MembershipState.REMOVE_UNREACHABLE_WITH_MEMBER_STATUS.contains(m.status())
                && !localGossip.hasMember(m.uniqueAddress())) {
            prunedRemote = prunedRemote.prune(Gossip.vclockName(m.uniqueAddress()));
        }
    }
    Gossip merged = prunedRemote.merge(prunedLocal);
    if (isVClockPruningCollision(merged, remoteGossip) || isVClockPruningCollision(merged, localGossip)) {
        return merged.incrementVersion(vclockNode);
    }
    return merged;
}
```

此外，在 `receiveGossip` 的 `VectorClock.Same` 分支里也不再假设“时钟相同则内容必相同”，而是显式比较 `sameGossipState(remoteGossip, localGossip)`——一旦发现载荷不一致，立刻走 `mergeConflictingGossips` 并递增本节点时钟，让新合并状态重新扩散到全网！

### 4.4 `GossipTargetSelector`：如何加速收敛

[GossipTargetSelector.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/GossipTargetSelector.java) 不是纯随机挑目标，它有两个加速技巧：

- **偏爱不同视图的节点**：以 `gossip-different-view-probability`（默认 `0.8`）的概率优先挑选**不在 `seenBy` 集合里**的可达成员，确保新状态呈指数级扩散；规模超过 `reduce-gossip-different-view-probability`（默认 `400`）时线性衰减到 `0.08`，避免尾声阶段大量节点同时向少数未同步节点蜂拥。
- **Gossip Speedup Tick**：在 `ClusterCoreDaemon.gossipTick()` 中，只要 `membershipState.isGossipSpeedupNeeded()` 为真（存在 `Down` 节点，或看过最新版本的节点不到一半），就会在 `1/3` 和 `2/3` 个 `gossip-interval` 处额外调度两次加速 tick，把单轮扩散频率提高 3 倍。

---

## 五、为什么 Cluster 不需要 Raft/Paxos 选主？

现在我们可以正面回答开篇第一个问题了。打开 [MembershipState.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/MembershipState.java) 的 `leaderOf` 方法：

```java
// 摘自 MembershipState.java
public Optional<UniqueAddress> leaderOf(NavigableSet<Member> mbrs) {
    Reachability reachability = dcReachabilityExcludingDownedObservers();
    boolean allReachable = reachability.isAllReachable();
    List<Member> reachableMembersInDc = new ArrayList<>();
    for (Member m : mbrs) {
        if (m.dataCenter().equals(selfDc) && m.status() != MemberStatus.Down) {
            if (allReachable || reachability.isReachable(m.uniqueAddress())
                    || m.uniqueAddress().equals(selfUniqueAddress)) {
                reachableMembersInDc.add(m);
            }
        }
    }
    if (reachableMembersInDc.isEmpty()) {
        return Optional.empty();
    }
    for (Member m : reachableMembersInDc) {
        if (LEADER_MEMBER_STATUS.contains(m.status())) {
            return Optional.of(m.uniqueAddress());
        }
    }
    return Optional.of(Collections.min(reachableMembersInDc, Member.LEADER_STATUS_ORDERING).uniqueAddress());
}
```

**没有一轮选主 RPC，没有任期（Term），也没有选举投票！** 原因在于：

1. **Leader 只是一个确定性纯函数**：把本数据中心内所有可达的非 `Down` 成员按 `Member.ORDERING`（地址排序）排在最前的 `Up`/`Leaving`/`PreparingForShutdown`/`ReadyForShutdown` 节点就是 Leader（若全员都在加入/弱可达，则按 `LEADER_STATUS_ORDERING` 选出）。
2. **Leader 仅在收敛时履职**：正常情况下，只要全网 Reachable 且所有活跃成员都 `seen` 了当前 Gossip 版本，所有节点算出的 Leader **必然是同一个节点**。而一旦出现不可达（比如网络分区），`convergence(...)` 返回 `false`——Leader **主动暂停** `Joining → Up`、`Leaving → Exiting` 和成员移除动作，防止两边各自分裂演化！
3. **代价是什么？** 网络分区期间，两边的确可能各自选出一个 Leader（日志明确写着 `is the new leader among reachable nodes (more leaders may exist)`）。怎么打破僵局、裁决哪边活哪边死？那就是下一篇 **Split Brain Resolver（SBR）** 的主场。

至于检测节点不可达的底层心跳，[ClusterHeartbeatSender.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterHeartbeatSender.java) 采用**一致性排序环**：它订阅 `MemberEvent` 与 `ReachabilityEvent` 自主维护同 DC 成员环，默认每个节点只向环上顺时针方向接下来的 **`monitored-by-nr-of-members = 9`** 个健康邻居发心跳（同时继续探测已离环但仍不可达的 `oldReceiversNowUnreachable` 以便感知其恢复）。即使集群扩容到 1000 节点，每个节点的心跳扇出依然是 $O(1)$ 的常数开销！

```mermaid
sequenceDiagram
    participant HBS as "ClusterHeartbeatSender (环上探测)"
    participant FD as "PhiAccrualFailureDetector (threshold=8.0)"
    participant CCD as "ClusterCoreDaemon"
    participant Peer as "对端 ClusterCoreDaemon"

    HBS->>FD: 心跳超时 (!isAvailable)
    CCD->>CCD: ReapUnreachableTick 扫描
    CCD->>CCD: 更新 Reachability (Unreachable) + 递增 VectorClock
    CCD->>Peer: GossipEnvelope / GossipStatus
    Note over CCD: convergence() == false，Leader 暂停推进成员状态
```

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [Cluster.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/Cluster.java) | `cluster/.../cluster/Cluster.scala` | `AbstractExtensionId<Cluster>`；延迟初始化 `downingProvider()`；保留 `registerOnMemberUp` / `registerOnMemberRemoved` |
| [ClusterActorRefProvider.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterActorRefProvider.java) | `cluster/.../cluster/ClusterActorRefProvider.scala` | 覆写 `createRemoteWatcher` 返回 `ClusterRemoteWatcher` |
| [ClusterDaemon.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterDaemon.java) | `cluster/.../cluster/ClusterDaemon.scala`（`ClusterDaemon`） | 拆分顶层类；挂载 `CoordinatedShutdown` 离开与关闭任务 |
| [ClusterCoreSupervisor.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterCoreSupervisor.java) | `cluster/.../cluster/ClusterDaemon.scala`（`ClusterCoreSupervisor`） | 子 Actor 崩溃即自停并触发 `cluster.shutdown()` |
| [ClusterCoreDaemon.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterCoreDaemon.java) | `cluster/.../cluster/ClusterDaemon.scala`（`ClusterCoreDaemon`） | 对齐 `#4032`/`#4534`（Exiting 守卫）、`#4616`（全集群关闭检测）与 `#4618`（`mergeConflictingGossips` 裁剪碰撞修复） |
| [ClusterDomainEventPublisher.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterDomainEventPublisher.java) | `cluster/.../cluster/ClusterDomainEventPublisher.scala` | 保留 `InitialStateAsSnapshot` / `InitialStateAsEvents` 与 diff 发布 |
| [SeedNodeProcess.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/SeedNodeProcess.java) 等 3 类 | `cluster/.../cluster/ClusterDaemon.scala`（`SeedNodeProcess` 等） | 拆分为 `SeedNodeProcess`、`FirstSeedNodeProcess`、`JoinSeedNodeProcess`；保留 `#4443` 兼容性检查异常兜底 |
| [JoinConfigCompatChecker.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/JoinConfigCompatChecker.java) | `cluster/.../cluster/JoinConfigCompatChecker.scala` | 过滤 `sensitive-config-paths`，忽略 `BadPath`/`NotResolved` |
| [Member.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/Member.java) / [MemberStatus.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/MemberStatus.java) | `cluster/.../cluster/Member.scala` | `MemberStatus` 枚举含 9 个状态及 `ALLOWED_TRANSITIONS`；`AGE_ORDERING` 校验同 DC |
| [VectorClock.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/VectorClock.java) | `cluster/.../cluster/VectorClock.scala` | 双有序迭代器 `compareTo` + `TreeMap` 实现 |
| [Gossip.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/Gossip.java) | `cluster/.../cluster/Gossip.scala` | 对齐 `#4616` `statusPriority`、单侧 `Down`/`Exiting` 丢弃、`seenDigest` 排序逗号拼接；手写 Protobuf 序列化（零 `protoc`） |
| [GossipTargetSelector.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/GossipTargetSelector.java) | `cluster/.../cluster/GossipTargetSelector.scala` | 保留视图差异概率衰减与跨 DC 选择 |
| [MembershipState.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/MembershipState.java) | `cluster/.../cluster/MembershipState.scala` | 对齐 `#4540` 排除 Down 观察者、`#4452` `isGossipSpeedupNeeded` |
| [Reachability.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/Reachability.java) | `cluster/.../cluster/Reachability.scala` | 对齐 `#4619` `pruneAllReachable` 与同版本 `mergeRecords` |
| [ClusterHeartbeatSender.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterHeartbeatSender.java) | `cluster/.../cluster/ClusterHeartbeatSender.scala` | 环序固定扇出探测，支持 `oldReceiversNowUnreachable` 恢复探测 |
| [ClusterReadView.java](../../../tapio-cluster/src/main/java/io/github/espen7/tapio/cluster/ClusterReadView.java) | `cluster/.../cluster/ClusterReadView.scala` | 保留 `#4621` 基于 `Gossip` 与 `UniqueAddress` 直接刷新视图；`CurrentClusterState` 保持 5 字段结构 |

> [!NOTE]
> **范围边界说明**：`tapio-cluster` 的 `ClusterMessageSerializer` 同样基于 `CodedInputStream`/`CodedOutputStream` 手写编解码（零 `protoc` 依赖），且在 JSON 解析上显式限制拒绝 `include`/`${`。虽然内部数据模型保留了 `dataCenter` 字段和跨 DC 路由代码，但 **Multi-DC 的 `DataCenterReachabilityEvent` / `unreachableDataCenters` 与 `ClusterMetrics` 暂未移植**。

---

## 读完源码的实战直觉与避坑指南

1. **全部节点的 `seed-nodes` 顺序必须严格一致**：只有列表第一位的节点会走 `FirstSeedNodeProcess` 并在超时/全 Nack 后自举建集群。如果节点 A 觉得自己是首位、节点 B 也觉得自己是首位，冷启动时两边可能同时自举形成两个互不联通的集群。
2. **理解“新节点卡在 `Joining`”的第一排查点**：`Joining → Up` 依赖 Leader 的 `convergence()` 返回 `true`。只要集群里哪怕有 **1 个**节点处于 `Unreachable` 且没被 `Down` 掉，Leader 就会拒绝推进新节点（除非启用了 `allow-weakly-up-members` 让它先变成 `WeaklyUp`）。
3. **优雅发布必须走 `leave` 而非直接 `kill -9`**：节点被 `Down` 后不仅会触发 `AddressTerminated` 和重连隔离，还可能触发单例/分片的强制接管风险；走 `CoordinatedShutdown` 的 `leave → Exiting → ExitingConfirmed → Removed` 路径，才能确保集群平滑收敛、不阻塞其他节点扩容。
4. **注意 `min-nr-of-members` 与 `Joining` 阶段的交互**：在 `leaderActionsOnConvergence` 中，`isMinNrOfMembersFulfilled()` 未满足前，所有成员都会停留在 `Joining` / `WeaklyUp`。配置了最小成员数或角色最小数时，务必确保启动脚本会同时拉起足够的节点。

---

Gossip 和确定性 Leader 完美解决了“正常与弱波动下的最终一致”，但它天生有一个无法靠自己跨越的悬崖：当网络真的劈成两半，或者 A 连不上 B、B 连不上 C 但 A 和 C 互相连得通（间接触达）时，两边都在等对方恢复，convergence 永远卡在 `false`。下一篇，我们将剖析 **Split Brain Resolver（SBR）** 如何在 `stable-after` 窗口后，靠五大裁决策略和拓扑分析果断挥刀止损。

[返回总目录](README.md) | [上一篇：09 · Classic Remoting（下）](09-remoting-endpoint-and-failure-detection.md) | [下一篇：11 · Cluster 核心（下）](11-cluster-split-brain-resolver.md)
