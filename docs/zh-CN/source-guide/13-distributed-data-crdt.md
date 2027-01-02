[返回总目录](README.md) | [上一篇：12 · Cluster Singleton](12-cluster-singleton.md) | [下一篇：14 · Cluster Sharding 终极篇](14-cluster-sharding.md)

# 13 · Distributed Data：无中心 CRDT 状态复制与 Delta 增量传播

上一篇的 Cluster Singleton 用尽心思保证“全集群同一时刻只有一个写入者”。但如果我们反过来问：能不能**每台节点都能立刻在本地写入，没有 Leader、没有选主、甚至发生网络分区也能各自读写**，等网络恢复后再自动收敛到完全一致的状态？

这就是 `tapio-distributed-data`（DData）给出的答案——基于 **CRDT（Conflict-free Replicated Data Type，无冲突复制数据类型）** 的无中心状态复制引擎。它既可以直接服务于业务侧的配置广播、在线成员表，也是第 14 篇 Cluster Sharding 存放分片位置与 `remember-entities` 的底层基石。

## 带着问题读源码

在打开 [Replicator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/Replicator.java) 之前，先带着这三个核心问题出发：

1. **为什么 `ORSet` 并发“添加 X”和“删除 X”之后，总能收敛到“X 存在”且不需要任何锁或中心仲裁？** 它的底层 `VersionVector` 和点（dot）因果上下文是怎么做到的？
2. **集群节点不断扩缩容，如果每个 CRDT 里永远留着已下线节点的 UID，元数据岂不是要无限膨胀？** 如何在不复活已删除元素的前提下安全剪枝？
3. **每次改集合里的一个元素都要把整个集合 Gossip 给全集群太浪费了，但只发增量（Delta）丢包或乱序怎么办？** `Replicator` 如何结合 Delta 传播与周期性 `Status`/`Gossip` 摘要反熵实现“平时极省流量，异常兜底收敛”？

---

## 一、CRDT 的代数直觉与入口架构

所有可在 DData 中复制的数据都实现 [ReplicatedData.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/ReplicatedData.java)，核心方法只有一个：`mergeData(ReplicatedData that)`。要让任意拓扑、任意乱序、任意重复投递的消息最终都收敛到同一状态，这个 `merge` 运算必须在数学上构成一个**半格（Join-Semilattice）**，满足三条铁律：

- **交换律**：`merge(A, B) == merge(B, A)` —— 不在乎先收到谁的数据；
- **结合律**：`merge(merge(A, B), C) == merge(A, merge(B, C))` —— 不在乎分组合并顺序；
- **幂等律**：`merge(A, A) == A` —— 不在乎网络重传导致重复合并。

在运行期，每个节点通过 [DistributedData.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/DistributedData.java) 扩展启动一个系统级 Actor [Replicator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/Replicator.java)（默认路径 `/system/ddataReplicator`）。如果集群已终止或本节点缺少 `tapio.cluster.distributed-data.role` 指定的角色，`DistributedData.replicator()` 会优雅退化为 `deadLetters`。

---

## 二、因果地基：`VersionVector` 与两阶段 `RemovedNodePruning`

### 1. `VersionVector`：严格双指针偏序比较

[VersionVector.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/VersionVector.java) 本质是一个 `SortedMap<UniqueAddress, Long>`。它的 `increment` 使用进程内共享的 `AtomicLong COUNTER` 生成单调递增版本号，`merge` 对每个节点键取最大值并**跳过缺失键的 `0L`**。

它的核心方法 `compareTo(VersionVector that)` 使用有序键**双指针同步扫描**，返回四种偏序关系 `After`、`Before`、`Same`、`Concurrent`：只要发现某一个键 `this > that` 且另一个键 `this < that`，立即短路返回 `Concurrent`。双指针实现还顺带区分了“键缺失”与显式存入 `0L`/负值的边界情形。

### 2. 两阶段已移除节点剪枝（`RemovedNodePruning`）

在集群长期运行后，死掉并被 `MemberRemoved` 的节点会残留在 `VersionVector` 和 `ORSet` 的 dot 中。如果节点 B 一声不吭地直接把 dead 节点 X 从自己的 `VersionVector` 里删掉，随后又收到了滞后的节点 C 发来含 X 的旧状态，X 的记录就会“借尸还魂”！

因此 DData 设计了由 [RemovedNodePruning.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/RemovedNodePruning.java) 与 [PruningState.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/PruningState.java) 共同约束的**两阶段剪枝协议**，并且**只允许在全可达（`unreachable.isEmpty()`）且由当前 Leader 发起**：

```mermaid
stateDiagram-v2
    [*] --> Normal: "数据包含 removedNode 历史记录"
    Normal --> PruningInitialized: "Leader 发现 allReachableClockTime 超过 maxPruningDissemination (默认 300s)"
    PruningInitialized --> PruningInitialized: "Gossip/Write 扩散时调用 addSeen(selfAddress)"
    PruningInitialized --> PruningPerformed: "owner 确认 allNodesSaw(all, init.seen())，调用 prune(removed, owner)"
    PruningPerformed --> PruningPerformed: "合并/清理时持续执行 pruningCleanup(removed)"
    PruningPerformed --> [*]: "超过 pruningMarkerTimeToLive (默认 6h) 后删除墓碑标记"
```

注意几个非常硬核的细节：

- **`allReachableClockTime` 停表机制**：`receiveClockTick()` 只有在 `unreachable.isEmpty()` 时才累加全可达逻辑时间；只要集群有不可达节点，剪枝计时与执行都会暂停，防止分区期间盲目剪枝。
- **单调合并**：`PruningState.merge` 严格遵循 `PruningPerformed > PruningInitialized`；当两个 `PruningInitialized` 的 `owner` 冲突时，按 `Member.ADDRESS_ORDERING` 选较小地址作为唯一 `owner`，避免双头并发剪枝。
- **墓碑防护窗**：完成剪枝后，`PruningPerformed(obsoleteTime)` 会保留 `pruning-marker-time-to-live`（默认 `6h`）。在这 6 小时内，任何带有 `removedNode` 历史信息的迟到 `DataEnvelope` 或 `Delta`，都会在 `DataEnvelope.merge` 与 `cleanedIfNeeded()` 中被 `pruningCleanup(removed)` 洗干净，绝不复活。

直接读 [Replicator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/Replicator.java) 中 `DataEnvelope.merge(DataEnvelope other)` 的骨架，能把整套剪枝与因果清理看得清清楚楚：

```java
public DataEnvelope merge(DataEnvelope other) {
    if (other.data == DeletedData.INSTANCE) {
        return DELETED_ENVELOPE;
    }
    Map<UniqueAddress, PruningState> mergedPruning = new HashMap<>(other.pruning);
    for (Map.Entry<UniqueAddress, PruningState> e : this.pruning.entrySet()) {
        mergedPruning.merge(e.getKey(), e.getValue(), (thatValue, thisValue) -> thisValue.merge(thatValue));
    }
    Map<UniqueAddress, PruningState> filteredMergedPruning = new HashMap<>();
    if (!mergedPruning.isEmpty()) {
        long currentTime = System.currentTimeMillis();
        for (Map.Entry<UniqueAddress, PruningState> e : mergedPruning.entrySet()) {
            PruningState ps = e.getValue();
            if (!(ps instanceof PruningState.PruningPerformed p && p.isObsolete(currentTime))) {
                filteredMergedPruning.put(e.getKey(), ps);
            }
        }
    }
    VersionVector cleanedDV = this.deltaVersions;
    VersionVector cleanedOtherDV = other.deltaVersions;
    for (UniqueAddress removedNode : mergedPruning.keySet()) {
        cleanedDV = cleanedDV.pruningCleanup(removedNode);
        cleanedOtherDV = cleanedOtherDV.pruningCleanup(removedNode);
    }
    VersionVector mergedDeltaVersions = cleanedDV.merge(cleanedOtherDV);
    DataEnvelope base = new DataEnvelope(
            cleaned(this.data, mergedPruning),
            filteredMergedPruning,
            mergedDeltaVersions);
    return base.mergeCleaned(cleaned(other.data, mergedPruning));
}
```

逐段看它的四个精巧步骤：① **墓碑吸收一切**：只要对方是 `DeletedData.INSTANCE` 直接返回 `DELETED_ENVELOPE`；② **先合剪枝状态再丢过期项**：即使某条 `PruningPerformed` 已经到了 `obsoleteTime`，本轮仍会先用全集 `mergedPruning` 把两侧数据和 `deltaVersions` 清洗干净，再从输出里移除它；③ **保留合并后的 `deltaVersions`**：确保后续因果 Delta 序列号不因状态合并而倒退；④ **`mergeCleaned` 类型强校验**：若合并后类型与既有数据类型不一致直接抛 `IllegalArgumentException`，由 `Replicator.write(...)` 捕获并回 `WriteNack`。

---

## 三、两大核心 CRDT：`ORSet` 与 `LWWRegister`

Tapio 按当前 Sharding 所需范围移植了最具代表性的两种 CRDT：`ORSet` 与 `LWWRegister`。

### 1. `ORSet`：Add-Wins、Dot 因果上下文与祖先快合并

[ORSet.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/ORSet.java) 内部只有两个不可变持久化字段：
- `Map<A, VersionVector> elementsMap`：每个存活元素及其关联的“点”（dot）集合；
- `VersionVector vvector`：整个集合已观察到的因果版本向量。

添加元素时，`add(node, element)` 递增 `vvector` 得到一个全新的全局唯一 dot（`VersionVector.create(node, nextVVector.versionAt(node))`），然后把 `element -> newDot` 写入 `elementsMap`；删除元素时，`remove(node, element)` 仅从 `elementsMap` 移除条目，同时**保留 `vvector` 不回退**。

当两个副本 `this` 和 `other` 执行 `dryMerge(other, addDeltaOp)` 时，Add-Wins 的魔法就体现在这三条判断里：
- **两边都有的元素**：保留在另一方 dot 中相等、或者**未被另一方 `vvector` 覆盖**（`other.vvector.versionAt(n) < v`）的 dot；
- **只在一方出现的元素**：只有当它携带的 dot **没有被另一方的 `vvector` 覆盖**时，才说明它是“对方还没观察到的新添加”，应当幸存！否则说明对方曾经见过并删掉了它，应当丢弃。
- **并发 Add 与 Remove**：删除方只知道它当时看到过的旧 dot，不知道并发添加方刚生成的新 dot；合并后新 dot 不在删除方的 `vvector` 中，于是元素幸存——**添加天然战胜并发删除**！

用一个具体推演感受一下它的威力：
1. 初始状态：节点 A 添加 `"x"`，得到 dot `{A -> 1}`，此时副本 A 与副本 B 都同步到：`elementsMap = {"x": {A -> 1}}`，`vvector = {A -> 1}`。
2. 发生网络分区：
   - 节点 B 删除 `"x"`：`elementsMap = {}`，但 **`vvector` 依然保留 `{A -> 1}`**；
   - 节点 A 再次添加 `"x"`：生成全新 dot `{A -> 2}`，`elementsMap = {"x": {A -> 2}}`，`vvector = {A -> 2}`。
3. 网络恢复执行 `B.dryMerge(A, false)`：检查只在 A 中出现的 `"x"`，它的 dot `{A -> 2}` 与 B 的 `vvector = {A -> 1}` 比较，结果不是 `After` 也不是 `Same`，说明 B 从未见过 `{A -> 2}`——于是 `"x"` 以 `{A -> 2}` 幸存！合并后 `vvector` 推进至 `{A -> 2}`。

对应到 [ORSet.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/ORSet.java) 中的关键实现，就是下面这几行：

```java
private static VersionVector mergeCommonDots(
        VersionVector lhsDots,
        VersionVector rhsVvector,
        VersionVector rhsDots,
        VersionVector lhsVvector) {
    TreeMap<UniqueAddress, Long> surviving = new TreeMap<>();
    for (Map.Entry<UniqueAddress, Long> e : lhsDots.versions().entrySet()) {
        UniqueAddress n = e.getKey();
        long v = e.getValue();
        if ((rhsDots.contains(n) && rhsDots.versionAt(n) == v) || rhsVvector.versionAt(n) < v) {
            surviving.merge(n, v, Math::max);
        }
    }
    for (Map.Entry<UniqueAddress, Long> e : rhsDots.versions().entrySet()) {
        UniqueAddress n = e.getKey();
        long v = e.getValue();
        if ((lhsDots.contains(n) && lhsDots.versionAt(n) == v) || lhsVvector.versionAt(n) < v) {
            surviving.merge(n, v, Math::max);
        }
    }
    return VersionVector.create(surviving);
}
```

> [!NOTE]
> 这里 `rhsDots.contains(n) && rhsDots.versionAt(n) == v` 是一个值得留心的对齐细节（修复了早期缺失键返回 `0L` 与显式 `0L` 混淆的边界）。

为了避免在同一个本地更新链上频繁做全表 `dryMerge`，`ORSet` 还用瞬态字段 `ancestor`（对应上游 Pekko 的 `FastMerge` trait）记录派生关系：当 `this == other || other.isAncestorOf(this)` 时直接 O(1) 返回 `this`。

此外，`ORSet` 实现了 `DeltaReplicatedData` 与 `RequiresCausalDeliveryOfDeltas`，其 `DeltaOp` 密封接口包含四个变体：
- `AddDeltaOp<A>`（单次或连续合并的添加）
- `RemoveDeltaOp<A>`（严格限定 `underlying.size() == 1` 的单元素移除，通过 `mergeRemoveDelta` 比对 `deleteDots` 精确剔除目标元素）
- `FullStateDeltaOp<A>`（如 `clear()` 生成的全量替换增量）
- `DeltaGroup<A>`（按序排列的复合增量列表，禁止嵌套）

### 2. `LWWRegister`：简单高效的最后写入胜出

[LWWRegister.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/LWWRegister.java) 只保存 `(UniqueAddress node, A value, long timestamp)`。默认时钟取 `Math.max(System.currentTimeMillis(), currentTimestamp + 1)`（也提供 `reverseClock()` 用于取最小值）。合并规则非常直接：谁的 `timestamp` 大谁赢；若时间戳恰好相等，则 `node.compareTo(this.node) < 0`（地址较小者）胜出，保证绝对确定性。

---

## 四、`Replicator` 读写路径与聚合器架构

为了不阻塞主 `Replicator` Actor，所有跨节点的直接读/写一致性请求都会派生一个临时子 Actor：继承自 [ReadWriteAggregator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/ReadWriteAggregator.java) 的 [WriteAggregator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/WriteAggregator.java) 或 [ReadAggregator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/ReadAggregator.java)。

```mermaid
flowchart LR
    Client["业务/Coordinator Actor"] -->|"Update / Get"| Rep["本地 Replicator"]
    Rep -->|"WriteLocal / ReadLocal"| Local["直接读写 dataEntries 并立即回复"]
    Rep -->|"WriteMajority* / WriteAll / WriteTo"| WA["WriteAggregator (临时子 Actor)"]
    Rep -->|"ReadMajority* / ReadAll / ReadFrom"| RA["ReadAggregator (临时子 Actor)"]
    WA -->|"primary (Delta 或 Write)"| NodesP["主目标节点组 (可达优先)"]
    WA -->|"timeout/5 后 secondary (最多 10 个)"| NodesS["次级补发节点组"]
    NodesP -->|"DeltaNack"| WA
    WA -->|"回退全量 Write"| NodesP
    RA -->|"Read"| NodesR["目标副本节点"]
    RA -->|"合并结果 -> ReadRepair"| Rep
    Rep -->|"ReadRepairAck"| RA
    RA -->|"GetSuccess / GetDataDeleted"| Client
```

这条路径里有四个极精妙的设计细节：

1. **一致性级别与多数派公式**：
   支持 `WriteLocal` / `WriteTo(n)` / `WriteMajority(timeout, minCap)` / `WriteMajorityPlus(timeout, additional, minCap)` / `WriteAll`，以及对应的 `Read*` 级别。其中 `ReadWriteAggregator.calculateMajority` 定义为：
   ```java
   public static int calculateMajority(int minCap, int numberOfNodes, int additional) {
       int majority = numberOfNodes / 2 + 1;
       return Math.min(numberOfNodes, Math.max(majority + additional, minCap));
   }
   ```
   并且 `*MajorityPlus` 与 `*All` 会自动排除处于 `Exiting` 状态的节点（`excludeExiting = true`），防止优雅下线拖垮多数派读写。
2. **主/次分组与 `timeout / 5` 补发**：
   `primaryAndSecondaryNodes()` 只先向恰好够达成一致性的主节点组（可达优先）发请求；若在 `timeout.dividedBy(5)` 后仍未收齐确认，定时器触发 `SendToSecondary`，向最多 `MAX_SECONDARY_NODES = 10` 个备用节点补发请求（在 `WriteAggregator` 里，若之前发的是 `DeltaPropagation`，此时还会把未确认的主节点直接升级为全量 `Write`）。
3. **写路径的 Delta 优先与 `DeltaNack` 自动回退**：
   `WriteAggregator` 优先发送 `DeltaPropagation(selfUniqueAddress, true, ...)`。如果远端因为缺前置增量回复了 `DeltaNack`，`WriteAggregator` 立刻对该发送方补发全量 `writeMsg`；远端合并后回复 `WriteAck`。
4. **读路径的 `ReadRepair`**：
   `ReadAggregator` 收齐目标副本数量并合并所有 `DataEnvelope` 后，**不会直接回复业务方**，而是先向本地父 `Replicator` 发送 `ReadRepair(key, envelope)` 并 `become(waitReadRepairAck(envelope))`，确保本地先持久化合并后的最新状态、收到 `ReadRepairAck`，再把 `GetSuccess` 返回给调用方。

---

## 五、Delta 传播 vs 两阶段 `Status`/`Gossip` 分片摘要反熵

除了显式直接读写的 `WriteAggregator` / `ReadAggregator`，`Replicator` 在后台还运行着两套互补的扩散引擎：

| 机制 | 默认周期 | 职责 | 防护与优化 |
| --- | --- | --- | --- |
| **Delta 传播**（`DeltaPropagationSelector`） | `max(200ms, gossipInterval / 5)` | 把刚发生的 `ORSet` 等增量快速推给一小片节点 | 每轮轮询 `nodesSliceSize`（2~10 个）；按 `fromSeqNr`–`toSeqNr` 严格检查因果连续性，缺洞回 `DeltaNack`；增量逻辑尺寸达到 `max-delta-size`（默认 `50`）时替换为 `NO_DELTA_PLACEHOLDER` 迫使走全量 Gossip |
| **两阶段 Gossip 反熵**（`Status` / `Gossip`） | `gossip-interval = 2s` | 随机挑一个对端节点交换 SHA-1 摘要，仅拉取/推送有差异的键 | 键数超过 `max-delta-elements`（默认 `500`；Sharding 专属 Replicator 默认覆盖为 `5`）时按 `Math.abs(key.hashCode() % totChunks)` 分片轮转，每拍最多发 10 片；`Gossip` 消息按 `maxFrameSize - 128` 分包并 zlib 压缩 |

下面这张时序图展示了两阶段摘要反熵是如何同时完成“推送对方缺失/陈旧的数据”与“索要己方缺失的数据”的：

```mermaid
sequenceDiagram
    participant A as "Replicator A"
    participant B as "Replicator B"

    Note over A: "GossipTick 触发，计算或复用惰性 SHA-1 摘要"
    A->>B: "Status(digests, chunk, totChunks, toUid, fromUid)"
    Note over B: "校对 chunk 合法性 + 对比 localDig"
    Note over B: "otherDifferentKeys: 双方都有但摘要不同"
    Note over B: "missingInA: B 有但 A 没有"
    Note over B: "missingInB: A 有但 B 没有"
    B->>A: "Gossip(otherDifferent + missingInA, sendBack = !otherDifferent.isEmpty())"
    B->>A: "Status(missingInB -> NOT_FOUND_DIGEST, chunk, totChunks)"
    Note over A: "合并收到的 Gossip；若 sendBack=true 则回传更新后的键"
    A->>B: "Gossip(updatedKeys, sendBack = false)"
```

顺便记住 `Replicator` 中三个很能体现工程老练度的保护细节：

1. **Delta 因果序列号校验（`receiveDeltaPropagation`）**：
   对于实现了 `RequiresCausalDeliveryOfDeltas` 的增量（如 `ORSet.DeltaOp`），接收端按 `(key, fromNode)` 查出当前已应用的 `currentSeqNr`，严格执行三分支判断：
   ```java
   if (currentSeqNr >= delta.toSeqNr()) {
       if (reply) replyTo.tell(Internal.WriteAck.INSTANCE, getSelf()); // 已应用，幂等确认
   } else if (delta.fromSeqNr() > currentSeqNr + 1) {
       if (reply) replyTo.tell(Internal.DeltaNack.INSTANCE, getSelf()); // 缺洞，逼对端回退全量 Write
   } else {
       Internal.DataEnvelope stamped = new Internal.DataEnvelope(
               env.data(), env.pruning(), VersionVector.create(fromNode, delta.toSeqNr()));
       writeAndStore(key, stamped, reply); // 恰好连续，应用并推进因果水位
   }
   ```
   这一小段逻辑正是“Delta 传播不怕丢包、不怕乱序、不怕重传”的核心开关。
2. **System UID 过滤（防重启串台）**：`Status`/`Gossip` 实现 `DestinationSystemUid`（校验 `toSystemUid` 必须等于自身 `longUid`）；`Read`/`Write`/`DeltaPropagation` 实现 `SendingSystemUid`（校验 `fromNode` 必须在 `knownSenderNodes` 中）。刚被 `MemberRemoved` 的节点会立即从 `knownSenderNodes` 剔除，杜绝旧实例残留消息污染新集群。
3. **`DeletedData` 墓碑与不可复活契约**：删除操作（`Delete`）不会物理抹除 map 条目，而是写入共享单例 `DeletedData.INSTANCE`（摘要为 `EMPTY`）。此后再对同键执行 `Get` / `Update` / `Delete` 会分别返回 `GetDataDeleted`、`UpdateDataDeleted` 或无栈追踪异常 `DataDeleted`（实现 `NoStackTrace`），保证删除语义在并发复制下永久稳定。
4. **惰性摘要、确定性序列化与前缀订阅**：`setData` 在没有订阅者时仅记录占位符 `LAZY_DIGEST`，等到真正 Gossip 时才计算 SHA-1；为了保证不同 JVM 上的同一个 `ORSet` 算出的 SHA-1 完全一致，[ReplicatedDataSerializer.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/protobuf/ReplicatedDataSerializer.java) 在编码前会**按元素序列化字节的无符号字典序排序**，全量 `ORSet` 再做 zlib 压缩。订阅端既支持精确键订阅，也支持尾缀 `*` 的**前缀通配符订阅**（如 `foo*`），变更在 `notify-subscribers-interval`（默认 `500ms`）批量通过 `FlushChanges` 推送 `Changed` / `Deleted` / `Expired`。

### 关键默认配置速查（`tapio.cluster.distributed-data`）

| 配置项 | 默认值 | 源码用途 |
| --- | --- | --- |
| `gossip-interval` | `2s` | `Status`/`Gossip` 摘要反熵周期；Delta 周期为其 `1/5`（下限 `200ms`） |
| `notify-subscribers-interval` | `500ms` | `FlushChanges` 批量通知订阅者周期 |
| `max-delta-elements` | `500` | 单轮 `Status` 分片阈值（Sharding 内嵌 Replicator 覆写为 `5`） |
| `delta-crdt.enabled` / `max-delta-size` | `on` / `50` | 是否启用 Delta 传播及单键累积增量尺寸上限 |
| `pruning-interval` / `max-pruning-dissemination` | `120s` / `300s` | 剪枝检查周期与节点移除后的全可达等待窗口 |
| `pruning-marker-time-to-live` | `6h` | `PruningPerformed` 墓碑保留时长 |
| `log-data-size-exceeding` | `10 KiB` | `PayloadSizeAggregator` 单键体积告警阈值 |
| `serializer-cache-time-to-live` | `10s` | `ReplicatorMessageSerializer.SmallCache` 缓存存活时间 |

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [DistributedData.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/DistributedData.java) | `distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/DistributedData.scala` | 扩展入口单 API，按角色校验退化到 `deadLetters` |
| [Replicator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/Replicator.java) | `distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala` | 使用 Java 25 `sealed interface` 与 `record` 表达命令/一致性级别/协议消息；已对齐 `DeletedData`、`ReadRepair`、`Status`/`Gossip` 分片摘要、`DeltaPropagation`、`SendingSystemUid`/`DestinationSystemUid`、`RemovedNodePruning` 与 `expire-keys-after-inactivity` |
| [ReadWriteAggregator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/ReadWriteAggregator.java) / [WriteAggregator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/WriteAggregator.java) / [ReadAggregator.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/ReadAggregator.java) | `Replicator.scala` 内聚合器 Actor | 拆分为独立顶层 Java 类，完整对齐 `calculateMajority`、`timeout/5` 二级补发、`MAX_SECONDARY_NODES = 10`、`DeltaNack` 回退与 `ReadRepair` |
| [VersionVector.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/VersionVector.java) | `distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala` | 双指针有序键扫描 `compareTo` 与 `merge` 跳过缺键 `0L` |
| [ORSet.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/ORSet.java) | `distributed-data/.../ORSet.scala`、`FastMerge.scala` | 未独立抽象 `FastMerge` trait，内聚为 `ancestor` / `isAncestorOf`；完整对齐 `AddDeltaOp`、`RemoveDeltaOp`、`FullStateDeltaOp`、`DeltaGroup`、`prune` 与 `pruningCleanup` |
| [LWWRegister.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/LWWRegister.java) | `distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala` | 支持 `defaultClock()` 与 `reverseClock()` |
| [DeltaPropagationSelector.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/DeltaPropagationSelector.java) | `distributed-data/.../DeltaPropagationSelector.scala` | 抽象类承载增量缓存、轮询切片（2~10 节点）、`NO_DELTA_PLACEHOLDER` 截断与已扩散条目回收 |
| [PruningState.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/PruningState.java) / [RemovedNodePruning.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/RemovedNodePruning.java) | `PruningState.scala`、`ReplicatedData.scala` | `PruningState` 以 `sealed interface` 建模 `PruningInitialized` 与 `PruningPerformed` |
| [ReplicatedDataSerializer.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/protobuf/ReplicatedDataSerializer.java) / [ReplicatorMessageSerializer.java](../../../tapio-distributed-data/src/main/java/io/github/espen7/tapio/cluster/ddata/protobuf/ReplicatorMessageSerializer.java) | `distributed-data/.../protobuf/*.scala` | 注册 id `11`/`12`，使用 `protobuf-java` `CodedInputStream`/`CodedOutputStream` 手写编解码（未做与原版 Pekko 字节级互通校验）；保留 `SmallCache`（容量 4，TTL 10s）与 `ORSet` 排序后 zlib 压缩 |

> [!WARNING]
> **明确的范围边界**：Tapio 的 `tapio-distributed-data` **未移植**基于 LMDB 的磁盘持久化 `DurableStore`（因此 `durable.keys` 保持 `[]`），也**未移植**当前 Sharding 未使用的 CRDT 类型：`GCounter`、`PNCounter`、`ORMap`、`ORMultiMap`、`LWWMap`、`PNCounterMap`、`Flag`、`GSet`。

---

## 读完源码的实战直觉与避坑指南

1. **DData 不是分布式关系数据库，单键体积务必克制**：[reference.conf](../../../tapio-distributed-data/src/main/resources/reference.conf) 默认超过 `10 KiB` 就会告警。遇到大集合（比如 Sharding 的 `remember-entities`），应像第 14 篇那样**人为分桶拆成多个键**，让 Delta 传播和 Gossip 摘要分片能够真正生效。
2. **慎用 `Delete`，删除会产生永久墓碑**：`DeletedData` 不能被重新 `Update` 复活，也不能通过普通 TTL 消去（除非配合 `expire-keys-after-inactivity`）。如果你的业务键会被反复创建/清空/再创建，应该用 `ORSet.clear(...)` 而不是 `Replicator.Delete`。
3. **写 `ORSet` 更新函数时，只传增量链，不要每次重建新对象**：`Update` 回调里基于入参 `existing` 调用 `existing.add(...)` / `existing.remove(...)`，`Replicator` 才能拿到 `drd.delta()` 走 Delta 传播路径；一旦你在外部自己 `new ORSet<>(...)`，就会退化成低效的全量传播。
4. **`*Majority` 读写要留意集群是否有不可达或 Exiting 节点**：频繁扩缩容的集群里，协调器状态等关键读写建议采用 `*MajorityPlus`（它会自动排除 `Exiting` 节点），同时给 `Replicator` 单独配置 `tapio.actor.internal-dispatcher`，防止业务压力饿死反熵心跳。

---

至此，我们已经攒齐了构建分布式有状态引擎的最后一块拼图：Actor 模型、Remoting、Cluster 与 SBR、Cluster Singleton、Distributed Data。下一篇全系列终极收官：[14 · Cluster Sharding 终极篇：Entity 路由、协调器、Rebalance、钝化与记住实体](14-cluster-sharding.md)。

[返回总目录](README.md) | [上一篇：12 · Cluster Singleton](12-cluster-singleton.md) | [下一篇：14 · Cluster Sharding 终极篇](14-cluster-sharding.md)
