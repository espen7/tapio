[返回总目录](README.md) | [上一篇：13 · Distributed Data](13-distributed-data-crdt.md)

# 14 · Cluster Sharding 终极篇：Entity 路由、协调器、Rebalance、钝化与记住实体

走到这里，我们终于来到 Tapio（兼 Apache Pekko Classic）源码阅读系列的终极篇章。前 13 篇打磨的每一块积木——Actor 监督与 Stash/Timers、Remoting 可靠通道、Cluster 成员视图与 SBR、Lease 协调接口、Cluster Singleton 优雅交接、Distributed Data 无中心 CRDT——在 `tapio-cluster-sharding` 里严丝合缝地咬合在一起，组装成了一台**位置透明、弹性扩缩容、自动故障转移的分布式有状态实体引擎**。

## 带着问题读源码

作为整个系列的总检阅，带着这三个问题通读 Sharding 的四层架构：

1. **业务方只管向本地 `ShardRegion` 扔一条带 `entityId` 的消息，它根本不知道目标实体活在集群哪台机器上——甚至那个实体可能压根还没创建。** 这条消息要经过哪些组件、哪些缓冲与握手，才能精准且尽量保序地抵达目标 Entity？
2. **当新节点加入触发 Rebalance，如果旧节点还在处理在途消息怎么办？** `ShardCoordinator` 如何保证一个分片在迁移瞬间不会在两台节点上同时“双活”？
3. **成千上万个实体不可能永久驻留内存，节点宕机后又希望能自动拉起特定实体——`EntityPassivationStrategy` 与 `remember-entities` 这两套看似矛盾的机制是如何协同工作的？**

---

## 一、全景装配图：前 13 篇能力的集大成

打开 [ClusterSharding.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ClusterSharding.java)，它通过系统级单例 Guardian Actor `ClusterShardingGuardian`（默认路径 `/system/sharding`）串行托管所有组件，并按 `role` 隔离专属的 `Replicator`（注意 `reference.conf` 中 Sharding 专用的 DData 将 `max-delta-elements` 收紧为 `5`、`prefer-oldest = on`）：

```mermaid
flowchart TD
    Ext["ClusterSharding 扩展"] --> Guard["ClusterShardingGuardian (/system/sharding)"]
    Guard -->|"按 role 隔离"| Rep["专属 Replicator (DData)"]
    Guard -->|"ClusterSingletonManager + BackoffSupervisor"| Coord["DDataShardCoordinator (集群单例)"]
    Guard -->|"本机 hosting 或 Proxy"| Region["ShardRegion (消息路由与缓冲)"]
    Guard -.->|"remember-entities = on"| RESM["RememberEntityStarterManager (Region 子 Actor)"]
    Coord -->|"LWWRegister<State>"| Rep
    Coord -.->|"ORSet<String> allShards"| CStore["DDataRememberEntitiesCoordinatorStore"]
    Coord -->|"按分片派发"| RW["RebalanceWorker (临时子 Actor)"]
    Region -->|"按 shardId 懒创建"| Shard["Shard (Stash + Timers 容器 Actor)"]
    Shard -.->|"可选分片级 Lease"| Lease["LeaseProvider"]
    Shard -.->|"5 桶 ORSetKey"| SStore["DDataRememberEntitiesShardStore"]
    Shard -->|"HandOff 时创建"| Stopper["HandOffStopper (临时子 Actor)"]
    Shard -->|"按 entityId 懒创建"| Entity["Entity Actor (业务状态)"]
```

这个装配结构有三个极值得品味的细节：

- **双层保护托管协调器**：`startCoordinatorIfNeeded(...)` 用 `BackoffSupervisor.props(BackoffOpts.onStop(coordinatorProps, "coordinator", backoff, backoff * 5, 0.2).withFinalStopMessage(msg -> msg == Terminate.INSTANCE))` 包裹 `DDataShardCoordinator`，再交给 `ClusterSingletonManager` 托管，并传入 `Internal.TerminationMessages(Terminate.INSTANCE, PoisonPill.getInstance())`。这样既能应对协调器异常崩溃自动退避重启，又能在单例交接或丢租约时干脆利落地退出。
- **协调器与分片的隔离路径**：`ShardCoordinator` 路径固定为 `/system/sharding/<encTypeName>Coordinator/singleton/coordinator`；不具备业务 `role` 但需要发送消息的节点，调用 `startProxy(...)` 启动只做转发的代理 `ShardRegion`（`entityProps == null`）。
- **显式拒绝不支持的持久化模式**：在 [ClusterShardingSettings.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ClusterShardingSettings.java) 构造期，如果用户配置 `state-store-mode = "persistence"` 或 `remember-entities-store = "eventsourced"`，会直接抛出 `IllegalArgumentException`（Tapio 明确不包含 `tapio-persistence`）。

---

## 二、一条业务消息的完整生命周期

假设业务方在节点 A 向本地 `ShardRegion` 发了一条消息 `M`，而目标实体目前从未在集群中创建过：

```mermaid
sequenceDiagram
    participant Caller as "业务调用方 (节点 A)"
    participant RegA as "ShardRegion A"
    participant Coord as "DDataShardCoordinator (单例)"
    participant RegB as "ShardRegion B"
    participant ShardB as "Shard B"
    participant Entity as "Entity Actor"

    Caller->>RegA: "tell(M)"
    Note over RegA: "messageExtractor.entityId(M) & shardId(M)"
    Note over RegA: "regionByShard 无记录 -> append 到 shardBuffers"
    RegA->>Coord: "GetShardHome(shardId)"
    Note over Coord: "allocationStrategy.allocateShard(...) + 更新 LWWRegister<State>"
    Coord->>RegB: "HostShard(shardId) (启动 unAckedHostShards 重发定时器)"
    Coord->>RegA: "ShardHome(shardId, RegB)"
    RegB->>ShardB: "actorOf(Shard.props(...)) -> 加入 startingShards"
    RegB->>Coord: "ShardStarted(shardId) (取消重发)"
    RegA->>RegB: "flush shardBuffers -> 转发 M"
    Note over ShardB: "若在 awaitingLease / awaitingRememberedEntities 则 stash"
    ShardB-->>RegB: "ShardInitialized(shardId)"
    ShardB->>Entity: "getOrCreateEntity(entityId) -> tell(entityMessage(M))"
```

这里面藏着好几层“看似繁琐、实则缺一不可”的工程细节：

1. **`MessageExtractor` 解耦路由与载荷**：[ShardRegion.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ShardRegion.java) 先用 `entityId(M)` 过滤有效消息，再用 `shardId(M)` 决定归属分片；真正投递给实体 Actor 时才解包成 `entityMessage(M)`。内置的 `HashCodeMessageExtractor` 直接按 `Math.abs(id.hashCode()) % maxNumberOfShards` 取模。
2. **双层 `MessageBufferMap` + 容量预警**：
   - `ShardRegion.shardBuffers` 缓冲“还不知道家在哪”或“分片尚在 `startingShards` / `handingOff`”的消息（`buffer-size` 默认 `100000`，每增加 10% 容量输出日志，过半升级为 `warning` 并提示检查协调器与成员状态，打满则送死信）。
   - `Shard.messageBuffers` 则在 `Shard` 内部缓冲“单个实体正在 `RememberingStart`、`RememberingStop` 或 `Passivating`”的消息，防止与正在进行的异步存储或停机交错。
3. **继任协调器快速发现**：`ShardRegion` 维护与单例同序的 `membersByAge`（`{Up, Leaving, Exiting}`），并通过 `coordinatorMembers(...)` 按优先级向候选者指数退避重试 `Register`（初始 `max(100ms, retryInterval / 8)`，倍增至 `retryInterval`）。当老主退位、新候选出现时，哪怕旧连接还没断开，它也会通过 `needsSuccessorDiscovery` 主动向更靠前的候选者注册，并用 `candidateRank` 拒绝陈旧的 `RegisterAck`。

来看 [ShardRegion.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ShardRegion.java) 中 `deliverMessage(Object msg, ActorRef snd)` 的分派主干：

```java
String shardId = messageExtractor.shardId(msg);
if (shardId == null || shardId.isEmpty()) {
    log().warning("{}: Shard must not be empty, dropping message [{}]", typeName, msg.getClass().getName());
    getContext().getSystem().deadLetters().tell(msg, snd);
    return;
}
ActorRef region = regionByShard.get(shardId);
if (region == null) {
    if (!shardBuffers.contains(shardId)) {
        if (coordinator != null) {
            coordinator.tell(new ShardCoordinator.Internal.GetShardHome(shardId), getSelf());
        }
    }
    bufferMessage(shardId, msg, snd);
    return;
}
if (region.equals(getSelf())) {
    Optional<ActorRef> maybeShard = getShard(shardId);
    if (maybeShard.isPresent()) {
        ActorRef shard = maybeShard.get();
        if (shardBuffers.contains(shardId)) {
            bufferMessage(shardId, msg, snd);
            deliverBufferedMessages(shardId, shard);
        } else {
            shard.tell(msg, snd);
        }
    } else {
        bufferMessage(shardId, msg, snd);
    }
} else {
    region.tell(msg, snd);
}
```

留意一个超细微的保序设计：即使 `maybeShard.isPresent()` 为 `true`，只要 `shardBuffers.contains(shardId)`（说明前面还有积压消息没排完），新消息依然要**先入队尾，再连同积压消息一起 `deliverBufferedMessages`**，确保不会“插队”超过比它先到的消息。而 `if (!shardBuffers.contains(shardId))` 才发 `GetShardHome`，避免热点分片在首页未返回前瞬间向协调器轰炸几万条重复查询。

---

## 三、`DDataShardCoordinator` 状态机、`RebalanceWorker` 与三大分配策略

### 1. 协调器状态机：先收全视图，再串行持久化变更

[ShardCoordinator.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ShardCoordinator.java) 定义了不可变快照 `State(shards, regions, regionProxies, unallocatedShards, rememberEntities)` 与 7 种 `DomainEvent`（`ShardRegionRegistered`、`ShardRegionProxyRegistered`、`ShardRegionTerminated`、`ShardRegionProxyTerminated`、`ShardHomeAllocated`、`ShardHomeDeallocated`、`ShardCoordinatorInitialized`）。

[DDataShardCoordinator.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/DDataShardCoordinator.java) 把这个 `State` 放进单个 `LWWRegisterKey<State>(typeName + "CoordinatorState")` 中，通过 `Replicator` 以 `*MajorityPlus`（默认 `read-majority-plus = 5`、`write-majority-plus = 3`，配合 `majority-min-cap = 5`）读写。启动与更新严格走状态切换：
- `waitingForInitialState` →（若非空）`waitingForStateInitialized`（执行 `watchStateActors` 等 `500ms` 观察已有 Region 是否存活）→ `active`；
- 每次状态变更调用 `update(evt, callback)` → `become(waitingForUpdate(...), false)` 并利用 `StashSupport` 暂存并发命令，等 `UpdateSuccess`（及可选的 `rememberShardAllocated` `UpdateDone`）返回后再 `unbecome()` 并回放缓冲请求；
- `hasAllRegionsRegistered()` 确保在 `aliveRegions.size() >= minMembers` 之前暂缓 `GetShardHome` 分配，避免刚启集群时所有分片全砸到第一台启动的节点上。

特别值得一看的是 [DDataShardCoordinator.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/DDataShardCoordinator.java) 的 `update(...)` 如何用两个布尔门控（`waitingForStateWrite` 与 `waitingForRememberShard`）协调双异步写入：

```java
@Override
protected <E extends Internal.DomainEvent> void update(E evt, Consumer<E> callback) {
    sendCoordinatorStateUpdate(evt);
    Receive waitingReceive;
    if (evt instanceof Internal.ShardHomeAllocated s
            && rememberEntities
            && !state.shards().containsKey(s.shard())) {
        rememberShardAllocated(s.shard());
        waitingReceive = waitingForUpdate(evt, Optional.of(s.shard()), true, true, callback);
    } else {
        waitingReceive = waitingForUpdate(evt, Optional.empty(), true, false, callback);
    }
    getContext().become(waitingReceive, false);
}
```

当首次分配一个启用了 `remember-entities` 的分片时，协调器会**并行**发出两条写入：① 向 `LWWRegisterKey<State>` 写入新的分片归属；② 向 `DDataRememberEntitiesCoordinatorStore` 的 `ORSetKey` 记录该分片 ID。`waitingForUpdate` 收到任意一方成功就把对应布尔位置 `false` 并保持等待；**只有两方都确认落盘后**，才调用 `unbecomeAfterUpdate(...)` 更新内存 `state` 并执行回调（发送 `HostShard` 与 `ShardHome`）。而如果中途收到 `UpdateTimeout`，会自动重试；如果收到 `Internal.Terminate`，则置 `terminating = true` 并 `stash()`，确保不会把半拉子状态留在内存里。

### 2. Rebalance 零双活交接：`RebalanceWorker` + `HandOffStopper`

每过 `rebalance-interval`（默认 `10s`），协调器询问分配策略是否需要迁移分片。一旦决定迁出分片 `S`，协调器为它派生一个临时子 Actor `RebalanceWorker`：

1. **广播 `BeginHandOff(S)` 给所有注册的 Region 与 Proxy**：让全集群先把 `S` 从本地 `regionByShard` 移除并缓冲后续发往 `S` 的消息，全部回复 `BeginHandOffAck(S)`（或目标 Region 终止）后，才进入下一步——这就是**避免旧节点新流量继续涌入的屏障**。
2. **进入 `stoppingShard()` 并向源 Region 发送 `HandOff(S)`**：源 `ShardRegion` 立刻丢弃自身对 `S` 尚余的缓冲消息（避免与新节点产生乱序），把 `S` 标记进 `handingOff`，并转发 `HandOff(S)` 给本地 `Shard`。
3. **`HandOffStopper` 有序停掉分片内所有实体**：`Shard` 取消所有定时器，派生 [ShardRegion.HandOffStopper](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ShardRegion.java) 向分片内所有活动实体发送 `handOffStopMessage`（默认 `PoisonPill`）并 `watch`。如果 5 秒未停会打 warning，到达 `handoff-timeout - 5s`（至少 1s）后强制 `stop(ref)`；全部 `Terminated` 后回复 `ShardStopped(S)`。
4. **反分配并触发重新定位**：`RebalanceWorker` 通知 `RebalanceDone(S, true)`。协调器写入 `ShardHomeDeallocated(S)`，清空 `rebalanceInProgress` 并重新派发被暂缓的 `GetShardHome(S)`，把分片安全分配给更空闲的新节点。

> [!TIP]
> 注意 `ShardRegion.java` 中的 `rehostAfterHandOff` 标记：如果协调器刚决定迁出分片 `S` 又迅速决定迁回本节点（`HostShard(S)` 在旧 `Shard` 完成 `handingOff` 之前就到了），`ShardRegion` 会记下 `rehostAfterHandOff.add(S)`，等旧 `Shard` 彻底终止后再拉起新实例，完美避开 Actor 重名冲突。

### 3. 三种内置分片分配策略横向对比

| 策略类 | 适用场景 | 分配与再平衡机理 |
| --- | --- | --- |
| [LeastShardAllocationStrategy.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/LeastShardAllocationStrategy.java)（及旧版 `ShardCoordinator.LeastShardAllocationStrategy`） | 通用负载均衡（默认） | 按 `rebalance-absolute-limit` 是否 `> 0` 自动切换：新版分两阶段逼近 `optimalPerRegion`，受 `max(1, min(relativeLimit * shards, absoluteLimit))` 限制；旧版（默认）按 `rebalance-threshold = 1` 与 `max-simultaneous-rebalance = 3` 迁出 |
| [ConsistentHashingShardAllocationStrategy.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ConsistentHashingShardAllocationStrategy.java) | 多实体类型同分片 ID 尽量亲和部署 | 使用 FNV-1a 哈希与 `VIRTUAL_NODES_FACTOR = 10` 构建 `TreeMap` 一致性哈希环，分配与 Rebalance 都把同 `shardId` 指向同一目标节点，受 `rebalanceLimit` 限流 |
| [ExternalShardAllocationStrategy.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/external/ExternalShardAllocationStrategy.java) | 人工调度、数据亲和、金丝雀搬迁 | 内部 `DDataStateActor`（在 `start()` 时创建）订阅 `LWWRegisterKey<ShardLocations>`（`shard-locations-<typeName>`）；由外部通过 `ExternalShardAllocationClient` 写入期望节点后，自动驱动分配与 Rebalance |

---

## 四、`Shard` 内部世界：`EntityState`、钝化、租约与记住实体

[Shard.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/Shard.java) 是整个 Sharding 模块里状态最密集的 Actor（1602 行）。它在启动阶段会依次穿过：
`awaitingLease()`（如果配置了分片级 `use-lease`）→ `awaitingRememberedEntities()`（如果开启了 `remember-entities`）→ 向父 Region 汇报 `ShardInitialized` 并 `unstashAll()` → 切入主循环 `idle()`（期间异步写记住实体存储时短暂切入 `waitingForRememberEntitiesStore`；HandOff 时切入 `awaitingHandOffStopper` 或 `awaitingLeaseCleanup`）。

### 1. 严格的 7 态 `EntityState` 状态机

每个实体在 `Entities` 容器里都严格处于以下 7 个密封状态之一，每次转换都经过 `transition(newState, entities)` 校验（开启 `fail-on-invalid-entity-state-transition` 时非法迁移直接抛异常，否则记 error 并放行）：

```mermaid
stateDiagram-v2
    [*] --> NoState
    NoState --> RememberedButNotCreated: "remember-entities 初始加载"
    NoState --> RememberingStart: "收到首条消息或 StartEntity (开启 remember)"
    NoState --> Active: "收到首条消息 (关闭 remember)"

    RememberedButNotCreated --> Active: "首条消息或 Starter 触发创建"
    RememberedButNotCreated --> RememberingStop: "EntitiesMovedToOtherShard"

    RememberingStart --> RememberingStart: "合并 ackTo 集合"
    RememberingStart --> Active: "UpdateDone 后创建 Actor"

    Active --> Passivating: "Passivate 请求或钝化策略触发"
    Active --> WaitingForRestart: "未钝化意外 Terminated (开启 remember)"
    Active --> NoState: "正常 Terminated (关闭 remember)"

    Passivating --> RememberingStop: "Terminated (开启 remember)"
    Passivating --> NoState: "Terminated (关闭 remember)"

    RememberingStop --> NoState: "UpdateDone 完成停止记录"

    WaitingForRestart --> RememberingStart: "被批量启动合并"
    WaitingForRestart --> Active: "RestartTerminatedEntity 或新消息抵达"
```

### 2. 钝化策略（`EntityPassivationStrategy`）

为了控制内存，[EntityPassivationStrategy.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/EntityPassivationStrategy.java) 提供 5 种实现：
- `Disabled`（关闭钝化——**注意 `rememberEntities()` 为 `true` 时强制返回 `Disabled`**，两者互斥！）
- `Idle`（默认 `passivate-idle-entity-after = 120s`，每 `idleAfter / 2` 扫描 `lastActivityNanos`）
- `LeastRecentlyUsed`（`lru`，基于 `LinkedHashMap(16, 0.75f, true)` 按访问序淘汰）
- `MostRecentlyUsed`（`mru`，基于列表淘汰 `order.size() - 2` 位置的倒数第二个元素，保护刚刚被触活的当前实体）
- `LeastFrequentlyUsed`（`lfu`，基于访问频次淘汰除当前实体外频次最低者）

无论策略触发还是实体主动发送 `ShardRegion.Passivate(stopMessage)`，`Shard` 都会把状态切到 `Passivating`，回发 `stopMessage` 并启动 `PassivationStopTimeout`（默认 `60s`）；若此时有新业务消息抵达，消息会被压入 `Shard.messageBuffers`，等旧实体彻底停稳后立即原地重启并排空缓冲，保证绝不乱序、绝不双实例。

下面摘录 [Shard.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/Shard.java) 中 `deliverMessage(...)` 对这 7 个状态的分支处理骨架：

```java
EntityState state = entities.entityState(entityId);
switch (state) {
    case Active active -> {
        List<String> entitiesToPassivate = passivationStrategy.entityTouched(entityId);
        active.ref().tell(payload, snd);
        passivateEntities(entitiesToPassivate);
    }
    case RememberingStart ignored -> appendToMessageBuffer(entityId, msg, snd);
    case RememberingStop ignored -> appendToMessageBuffer(entityId, msg, snd);
    case Passivating ignored -> appendToMessageBuffer(entityId, msg, snd);
    case WaitingForRestart ignored -> startAndDeliverRemembered(entityId, payload, snd, state);
    case RememberedButNotCreated ignored -> startAndDeliverRemembered(entityId, payload, snd, state);
    case NoState ignored -> {
        if (!rememberEntities) {
            ActorRef ref = getOrCreateEntity(entityId);
            List<String> entitiesToPassivate = passivationStrategy.entityTouched(entityId);
            ref.tell(payload, snd);
            passivateEntities(entitiesToPassivate);
        } else if (entities.pendingRememberedEntitiesExist()) {
            appendToMessageBuffer(entityId, msg, snd);
            entities.rememberingStart(entityId, Optional.empty());
        } else {
            appendToMessageBuffer(entityId, msg, snd);
            entities.rememberingStart(entityId, Optional.empty());
            rememberUpdate(Set.of(entityId), Set.of());
        }
    }
}
```

这个 `switch` 优雅地回答了所有并发边界问题：
- **`RememberingStart` / `RememberingStop` / `Passivating`**：一律先进 `Shard.messageBuffers`，绝不抢跑创建 Actor；
- **`WaitingForRestart` / `RememberedButNotCreated`**：因为存储里早就记住过它，收到真实业务消息时可以**立刻创建并取消退避重启定时器**（`cancelPendingRestart`），不用傻等 `entity-restart-backoff`（默认 `10s`）；
- **`NoState` 且已开启 `rememberEntities`**：如果当前已有另一批记住实体写入在途（`pendingRememberedEntitiesExist()`），直接把本实体并入下一批队列，避免并发写 DData 相互覆盖。

### 3. `remember-entities`：5 桶 `ORSetKey` 与批量限流恢复

开启 `remember-entities = on` 后，Tapio 利用 DData 提供了两级持久化存储：
- **协调器侧** [DDataRememberEntitiesCoordinatorStore.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/DDataRememberEntitiesCoordinatorStore.java)：用单个 `ORSetKey<String>("shard-<typeName>-all")` 记住所有曾经分配过的分片 ID，供新接管协调器并入 `unallocatedShards` 主动拉起分片。
- **分片侧** [DDataRememberEntitiesShardStore.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/DDataRememberEntitiesShardStore.java)：为了避免单个 `ORSet` 体积膨胀拖垮 Gossip，按 `Math.abs(entityId.hashCode() % 5)` 把每个分片拆成 **5 个分桶键** `shard-<typeName>-<shardId>-0` ~ `-4`；启动时并发拉取全部 5 桶（`maxReadAttemptsLeft = 15`），更新时把 `Started` / `Stopped` 按桶分组并发写入（写超时 `updatingStateTimeout / 4`，最多重试 `MAX_UPDATE_ATTEMPTS = 3` 次）。

当一个分片重新落户到新节点并加载出成百上千个已记住的实体 ID 时，如果一口气同时创建会瞬间打爆线程池。因此 `ShardRegion` 内部创建了一个 Region 级唯一的 [RememberEntityStarterManager.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/RememberEntityStarterManager.java)，保证限流跨该 Region 下的**所有分片**全局生效：
- `entity-recovery-strategy = "all"`（默认）：直接并发启动 [RememberEntityStarter.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/RememberEntityStarter.java)，把全部 `StartEntity` 发回 `ShardRegion`；
- `entity-recovery-strategy = "constant"`：串行排队，每次只启动 `number-of-entities`（默认 `5`）个、间隔 `frequency`（默认 `100ms`），直到前一个 Starter 收到全部 `StartEntityAck` 并终止后再调度下一批；
- 如果期间发现 `ackFromShardId != shardId`（说明开发者改过 `MessageExtractor` 哈希规则导致实体迁去了别的分片），Starter 在收尾时会发回 `Shard.EntitiesMovedToOtherShard`，自动清理原分片中的陈旧记忆！

### 4. 分片级租约与健康检查

- **分片级 `Lease`**：配置 `tapio.cluster.sharding.use-lease` 后，每个 `Shard` 获取名为 `<systemName>-shard-<typeName>-<shardId>`（或自定义前缀 + `-<shardId>`）的独立租约；未获租前停留在 `awaitingLease()` 并 `stash()` 所有业务消息；运行中收到 `LeaseLost` 立刻停掉自身及分片内所有实体；HandOff 期间若仍在初始化则进入 `awaitingLeaseCleanup()` 等待在途获取完成并安全释放。
- **健康检查**：[ClusterShardingHealthCheck.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ClusterShardingHealthCheck.java) 实现 `Supplier<CompletionStage<Boolean>>`，向 `tapio.cluster.sharding.healthcheck.names` 中的每个 `ShardRegion` 发送 `GetShardRegionStatus`，全部返回 `registeredWithCoordinator == true` 后锁存成功（超过 `disabled-after` 默认 `10s` 也放行，避免健康探针永久卡死启动）。

### 关键默认配置速查（`tapio.cluster.sharding`）

| 配置项 | 默认值 | 源码用途 |
| --- | --- | --- |
| `buffer-size` | `100000` | `ShardRegion` 与 `Shard` 各自消息缓冲上限（必须 `> 0`） |
| `rebalance-interval` | `10 s` | 协调器周期触发分配策略再平衡评估间隔 |
| `handoff-timeout` | `60 s` | `RebalanceWorker` 与 `HandOffStopper` 交接超时上限 |
| `shard-start-timeout` | `10 s` | `HostShard` 未收到 `ShardStarted` 时的重发间隔 |
| `passivate-idle-entity-after` / `passivation.stop-timeout` | `120 s` / `60 s` | 空闲钝化阈值与钝化停止消息强制终止等待时间 |
| `coordinator-state.write-majority-plus` / `read-majority-plus` | `3` / `5` | 协调器 `LWWRegister<State>` 读写一致性附加副本数 |
| `distributed-data.majority-min-cap` / `max-delta-elements` | `5` / `5` | Sharding 专属 Replicator 的多数派下限与分片摘要阈值 |
| `entity-recovery-strategy` | `"all"` | 记住实体恢复模式（`"all"` 或 `"constant"`，`5` 个 / `100 ms`） |
| `use-dispatcher` | `"tapio.actor.internal-dispatcher"` | `ClusterShardingGuardian`、Region 与协调器默认控制面 Dispatcher |

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [ClusterSharding.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ClusterSharding.java) | `cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ClusterSharding.scala` | 纯 Java 单一 API；通过惰性 `systemActorOf` 创建 `ClusterShardingGuardian`，按角色隔离 `Replicator`，使用 `BackoffSupervisor.onStop` 包装协调器 |
| [ClusterShardingSettings.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ClusterShardingSettings.java) | `ClusterShardingSettings.scala` | 构造期显式拒绝 `state-store-mode = "persistence"` 与 `remember-entities-store = "eventsourced"` |
| [ShardRegion.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ShardRegion.java) | `ShardRegion.scala` | 继承 `AbstractLoggingActorWithTimers`，对齐 `HandOffStopper`、`rehostAfterHandOff`、`#4473` 继任协调器发现、10% 缓冲水位日志与 `PhaseClusterShardingShutdownRegion` |
| [Shard.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/Shard.java) | `Shard.scala` | 使用 `StashSupport` + 7 态 `sealed interface EntityState`；完整对齐分片级 Lease、`awaitingLeaseCleanup`、`PassivationStopTimeoutForEntity` 与记住实体批量 `Update` |
| [ShardCoordinator.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ShardCoordinator.java) / [DDataShardCoordinator.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/DDataShardCoordinator.java) | `ShardCoordinator.scala` | 拆分为基类与 DData 实现，使用 `LWWRegisterKey<State>` + `RebalanceWorker` + `DomainEvent` 完整对齐状态机 |
| [LeastShardAllocationStrategy.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/LeastShardAllocationStrategy.java) | `internal/LeastShardAllocationStrategy.scala` | 按 `rebalance-absolute-limit` 区分新旧策略（旧版位于 `ShardCoordinator.LeastShardAllocationStrategy`） |
| [ConsistentHashingShardAllocationStrategy.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ConsistentHashingShardAllocationStrategy.java) | `ConsistentHashingShardAllocationStrategy.scala` | FNV-1a 哈希环，虚拟节点因子 `10` |
| [ExternalShardAllocationStrategy.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/external/ExternalShardAllocationStrategy.java) | `external/ExternalShardAllocationStrategy.scala` | **已知差异**：因未移植 DData `LWWMap`，改用 `LWWRegister<ShardLocations>` 存储期望分片位置，客户端通过 `WriteLocal` 写入 |
| [EntityPassivationStrategy.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/EntityPassivationStrategy.java) | `internal/EntityPassivationStrategy.scala` | 提供 `Disabled`、`Idle`、`LRU`、`MRU`、`LFU`；与 `remember-entities` 开启时自动互斥禁用 |
| [DDataRememberEntitiesShardStore.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/DDataRememberEntitiesShardStore.java) | `internal/DDataRememberEntitiesShardStore.scala` | 拆分为 5 桶 `ORSetKey`，对齐 `*MajorityPlus`/`*All`、15 次读重试与 3 次写重试 |
| [DDataRememberEntitiesCoordinatorStore.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/DDataRememberEntitiesCoordinatorStore.java) | `internal/DDataRememberEntitiesCoordinatorStore.scala` | **已知差异**：因未移植 DData `GSet`，改用 `ORSet<String>` 存储已分配分片集合 |
| [RememberEntityStarterManager.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/RememberEntityStarterManager.java) / [RememberEntityStarter.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/internal/RememberEntityStarter.java) | `internal/RememberEntityStarter.scala` | 拆分为 Region 级管理器与执行 Actor，确保 `constant` 速率恢复跨全部分片生效 |
| [ClusterShardingHealthCheck.java](../../../tapio-cluster-sharding/src/main/java/io/github/espen7/tapio/cluster/sharding/ClusterShardingHealthCheck.java) | `ClusterShardingHealthCheck.scala` | 通过 `GetShardRegionStatus` 校验注册状态，支持 `disabled-after` 放行 |

> [!WARNING]
> **明确的范围边界**：Tapio 不包含 `Persistence` / `EventSourced` 模式（`state-store-mode = "persistence"` 与 `remember-entities-store = "eventsourced"` 均被显式拒绝），也不包含 LMDB `DurableStore`（`durable.keys = []`）及 `ShardingFlightRecorder` / Multi-DC 扩展。

---

## 读完源码的实战直觉与避坑指南

1. **分片数量应该是节点上限的 ~10 倍，且一旦上线别随意改哈希规则**：分片太少会导致 Rebalance 粒度过粗、热点节点无法均匀摊平；分片太多则会放大 `DDataShardCoordinator` 的 `LWWRegister<State>` 体积与 `RebalanceWorker` 的开销。
2. **注意 `remember-entities` 与自动钝化的互斥陷阱**：源码 `EntityPassivationStrategy.create(settings)` 在 `rememberEntities() == true` 时直接返回 `Disabled.INSTANCE`。如果开了记住实体，同时你又希望释放冷实体内存，必须由业务实体自己根据定时/业务状态发送 `new ShardRegion.Passivate(stopMessage)`。
3. **一定要正确处理 `handOffStopMessage`**：默认是 `PoisonPill`，如果你自定义了停机消息（如 `GracefulStop`），实体必须尽快完成清理并 `context.stop(self)`；否则每次滚动发布或 Rebalance 都会在 `HandOffStopper` 卡满 `handoff-timeout`（默认 60s）再被强杀。
4. **给核心分片业务配齐 `min-nr-of-members` 与 `CoordinatedShutdown`**：前者借助 `hasAllRegionsRegistered()` 防止冷启动首节点瞬时过载；后者触发 `PhaseClusterShardingShutdownRegion` 让老节点把在途分片平稳交还给协调器，而不是等 SBR 强行踢除。

---

## 全系列收官总结

从第 1 篇的 `ActorCell` / `Mailbox` 调度微内核出发，一路穿行过 `Dispatcher`、`Supervisor`、`Remote` 传输与可靠重传缓冲、`Cluster` Gossip 与 Split Brain Resolver、`Cluster Singleton` 交接与租约、`Distributed Data` 无中心 CRDT，最终抵达第 14 篇 `Cluster Sharding`——你会发现 Apache Pekko / Tapio 真正令人惊叹的地方，从来不是某一个炫技算法，而是**每一层都严守 Actor 消息驱动与故障隔离边界**：用状态机取代共享锁、用 `stash` 与有限缓冲消化异步乱序、用幂等与世代号（UID / `identifyId` / `leaseAcquireAttempt`）消灭幽灵旧消息。

带着这套“消息即契约、状态机即防线”的直觉去读或写任何分布式系统，你都会多出一双穿透表象的眼睛。全系列至此完结，感谢一路同行！

[返回总目录](README.md) | [上一篇：13 · Distributed Data](13-distributed-data-crdt.md)
