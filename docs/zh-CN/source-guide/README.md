[返回中文文档目录](../README.md) | [开始阅读：01 · 从 ActorSystem.create 开始](01-actorsystem-and-actor-tree.md)

# Tapio 源码阅读指南（兼 Apache Pekko Classic 源码导读）

这是一套面向 Java 学习者的 **14 篇博客式深度源码阅读系列**。每一篇都从“带着问题读源码”出发，沿着真实的调用链路、状态机和并发不变量，带你从 `ActorSystem.create` 一路读到 `Cluster Sharding`。

> [!NOTE]
> **为什么读 Tapio，同时也是读懂 Apache Pekko Classic 的捷径？**
> Tapio 的 8 个模块基于 **Java 25**，严格对照 Apache Pekko 基线 commit `77c49de966`（由 `d7e421a2d0` → `2119e6719a` → `77c49de966` 同步对齐）进行 1:1 架构移植：
> - **保留了原汁原味的架构骨架**：类名、包结构、状态机、消息协议、位掩码与核心控制流均与上游保持一致。
> - **消除了 Scala 语法门槛**：没有隐式转换、self-type trait、模式匹配语法糖和宏，所有逻辑都用直白的 Java 25 代码表达（`VarHandle`、`Optional`、`CompletionStage`、虚拟线程等）。
> - **剔除了非核心包袱**：明确排除了 Pekko Typed、Persistence、Streams、Artery、Routing 与 I/O，聚焦 Classic Actor 运行时与高并发分布式核心栈，整套源码规模紧凑、可从头通读到尾。
>
> 每一篇末尾都附有 **“对照 Apache Pekko 上游”** 映射表：读完 Tapio，你再回头翻 Pekko 的 Scala 源码，就能做到按图索骥。

---

## 全景架构：8 个模块如何层层叠加

```mermaid
flowchart TB
    subgraph App["应用层：高并发有状态分布式服务"]
        Sharding["tapio-cluster-sharding\n(ClusterSharding / ShardRegion / Shard / Coordinator)"]
        Singleton["tapio-cluster-tools\n(ClusterSingletonManager / Proxy)"]
        DData["tapio-distributed-data\n(Replicator / ORSet / LWWRegister / VersionVector)"]
    end

    subgraph ClusterLayer["集群层：无中心成员管理与自治"]
        Cluster["tapio-cluster\n(ClusterCoreDaemon / Gossip / Reachability / SBR)"]
    end

    subgraph TransportLayer["通信与基础设施层"]
        Remote["tapio-remote\n(NettyTransport / ProtocolStateActor / Endpoint / Phi)"]
        Coord["tapio-coordination\n(Lease SPI)"]
        Disc["tapio-discovery\n(config / aggregate)"]
    end

    subgraph CoreLayer["核心层：本地 Classic Actor 运行时"]
        Actor["tapio-actor\n(ActorSystem / ActorCell / Mailbox / Dispatcher\nScheduler / EventStream / Serialization / Patterns)"]
    end

    Sharding --> Singleton
    Sharding --> DData
    Sharding --> Cluster
    Sharding --> Coord
    Singleton --> Cluster
    Singleton --> Coord
    DData --> Cluster
    Cluster --> Remote
    Cluster --> Coord
    Remote --> Actor
    Coord --> Actor
    Disc --> Actor
```

---

## 推荐阅读路线

你不必一口气读完 14 篇，可以按当前兴趣选择三条路线之一：

- **路线 A · 单机并发与响应式核心（第 01 → 06 篇）**
  适合想搞透“Actor 为什么能用极少线程支撑海量并发”“Mailbox 无锁状态机”“Let It Crash 故障隔离”“Java 25 虚拟线程如何融入 Actor 调度”的读者。
- **路线 B · 分布式网络与集群自治（第 07 → 11 篇）**
  适合想理解“Netty 之上的可靠系统消息投递”“Phi Accrual 故障检测数学原理”“为什么 Pekko Cluster 不用 Raft/Paxos 选主”“Split Brain Resolver 与间接触达裁决”的读者。
- **路线 C · 高并发有状态分布式服务（第 12 → 14 篇）**
  适合游戏服务器、实时仿真、物联网和分布式状态服务的开发者，看清楚如何用 Lease、CRDT、Singleton 拼出完整的 `Cluster Sharding`。

---

## 全部 14 篇导航目录

### 第一卷：本地 Classic Actor 运行时（`tapio-actor`）

| 篇目 | 核心问题 | 关键源码类 | 对应 Pekko 模块 |
| --- | --- | --- | --- |
| [01 · 从 ActorSystem.create 开始：启动链路、Guardian 树与 ActorRef 的秘密](01-actorsystem-and-actor-tree.md) | 为什么 `Provider` 构造和 `init` 要拆成两步？为什么不能直接 `new MyActor()`？外部 `actorOf` 为什么需要 `RepointableActorRef`？ | `ActorSystemImpl`、`LocalActorRefProvider`、`RepointableActorRef`、`UnstartedCell`、`ActorCell`、`Props`、`Deployer` | `pekko-actor` |
| [02 · 一条消息的奇幻漂流：tell、Mailbox 位状态机与 BatchingExecutor](02-mailbox-and-message-dispatch.md) | 一个 `int` 如何同时表达开启/关闭/调度/挂起？为什么系统消息永远先于普通消息？`BatchingExecutor` 如何做到嵌套合批与防死锁？ | `AbstractMailbox`、`Mailbox`、`Mailboxes`、`DefaultSystemMessageQueue`、`BatchingExecutor`、`AbstractNodeQueue` | `pekko-actor` |
| [03 · Dispatcher 调度引擎：生命周期、延迟关闭与 Java 25 虚拟线程](03-dispatcher-and-virtual-threads.md) | 没有 Actor 的 Dispatcher 什么时候关闭、再来消息怎么复活？`virtual-thread-executor` 和 `virtualize = on` 究竟有什么区别？ | `AbstractMessageDispatcher`、`MessageDispatcher`、`Dispatcher`、`PinnedDispatcher`、`ExecutorServiceDelegate`、`VirtualizedExecutorService` | `pekko-actor` |
| [04 · Let It Crash 的真相：Supervision、故障状态机与 DeathWatch](04-supervision-fault-handling-and-deathwatch.md) | 子 Actor 抛异常后为什么必须先挂起并等它的孩子们死完才重启？`watch` 和 `watchWith` 底层如何协作？`ReceiveTimeout` 为何不会互相打架？ | `ActorCell`、`ChildrenContainer`、`FaultHandling`、`SupervisorStrategy`、`DeathWatch`、`ReceiveTimeout` | `pekko-actor` |
| [05 · 时间轮、模式与工具箱：Scheduler、ask/pipe、Stash、Timers、FSM 与熔断](05-scheduler-patterns-and-actor-utilities.md) | 时间轮如何用位运算调度百万定时任务？`ask` 超时后迟到的回复去哪了？`TimerScheduler` 怎么保证重启后收不到上一世的定时器消息？ | `LightArrayRevolverScheduler`、`PromiseActorRef`、`ActorSelection`、`TimerSchedulerImpl`、`StashSupport`、`AbstractFSM`、`CircuitBreaker` | `pekko-actor` |
| [06 · 可观测与优雅退场：EventStream、日志管道、死信与 CoordinatedShutdown](06-eventstream-logging-and-coordinated-shutdown.md) | 按父类订阅事件如何做到读路径零锁？日志 Actor 自己崩溃或关机时日志怎么不丢？`ActorSystem.terminate()` 到底按什么顺序拆掉整棵树？ | `EventStream`、`SubclassifiedIndex`、`EventStreamUnsubscriber`、`LoggerMailbox`、`Slf4jLogger`、`DeadLetterListener`、`CoordinatedShutdown` | `pekko-actor`、`pekko-slf4j` |

### 第二卷：基础设施与 Classic Remoting（`tapio-actor` / `coordination` / `discovery` / `remote`）

| 篇目 | 核心问题 | 关键源码类 | 对应 Pekko 模块 |
| --- | --- | --- | --- |
| [07 · 走向分布式的三块基石：Serialization、Lease SPI 与 Service Discovery](07-serialization-coordination-and-discovery.md) | 序列化一个 `ActorRef` 怎么自动带上本机 IP 和端口？为什么分布式组件都在抢同一把 `Lease` 抽象？服务发现如何链式回退？ | `Serialization`、`SerializerWithStringManifest`、`Lease`、`LeaseProvider`、`Discovery`、`AggregateServiceDiscovery` | `pekko-actor`、`pekko-coordination`、`pekko-discovery` |
| [08 · Classic Remoting（上）：Netty 传输层、协议状态机与线协议编解码](08-remoting-transport-and-protocol.md) | 发送者调用 `tell` 时如何透明跨网？TCP 建链后还要经过哪一层握手状态机？如何做到零 `protoc` 依赖编解码线协议？ | `RemoteActorRefProvider`、`NettyTransport`、`TapioProtocolTransport`、`ProtocolStateActor`、`TapioPduCodec`、`DefaultMessageDispatcher` | `pekko-remote` |
| [09 · Classic Remoting（下）：Endpoint 可靠投递、隔离机制与 Phi 故障检测](09-remoting-endpoint-and-failure-detection.md) | 系统消息怎样做到不丢不乱序，而普通消息却只保证 at-most-once？被 Quarantine 的节点为何必须重启？Phi Accrual 的数学公式到底在算什么？ | `EndpointManager`、`ReliableDeliverySupervisor`、`EndpointWriter`、`EndpointReader`、`AckedSendBuffer`、`SeqNo`、`PhiAccrualFailureDetector`、`RemoteWatcher` | `pekko-remote` |

### 第三卷：Cluster 自治与高级分布式引擎（`tapio-cluster` / `tools` / `ddata` / `sharding`）

| 篇目 | 核心问题 | 关键源码类 | 对应 Pekko 模块 |
| --- | --- | --- | --- |
| [10 · Cluster 核心（上）：成员状态机、向量时钟与 Gossip 收敛引擎](10-cluster-gossip-and-membership.md) | 种子节点怎么完成加入握手？没有 Raft/Paxos，Cluster 凭什么确定唯一 Leader？向量时钟裁剪碰撞时 Gossip 怎么合并？ | `ClusterDaemon`、`ClusterCoreDaemon`、`SeedNodeProcess`、`VectorClock`、`Gossip`、`MembershipState`、`Reachability`、`ClusterHeartbeatSender` | `pekko-cluster` |
| [11 · Cluster 核心（下）：网络分区、间接触达与 Split Brain Resolver](11-cluster-split-brain-resolver.md) | 网络断成两半时，为什么必须等 `stable-after` 窗口才能杀节点？A 连 B、B 连 C 但 A 不连 C 的“间接触达”怎么裁决？五种 SBR 策略各自怎么选？ | `SplitBrainResolver`、`DowningStrategy`、`KeepMajority`、`StaticQuorum`、`KeepOldest`、`DownAllNodes`、`LeaseMajority`、`CoordinatedShutdownLeave` | `pekko-cluster` |
| [12 · Cluster Singleton：最老节点交接协议、租约保护与 Proxy 缓冲](12-cluster-singleton.md) | 全集群如何永远只认一个“最老节点”？平滑发布时新老单例怎么交接不双活？延迟获租的旧节点如何被 `PendingLeaseReleases` 拦下？ | `ClusterSingletonManager`、`ClusterSingletonProxy`、`PendingLeaseReleases`、`ClusterSingletonManagerSettings` | `pekko-cluster-tools` |
| [13 · Distributed Data：无中心 CRDT 状态复制与 Delta 增量传播](13-distributed-data-crdt.md) | 不用协调者，多个节点并发增删同一个集合怎么保证最终一致？下线节点为什么不能直接从版本向量删掉？Delta 增量传播和全量反熵怎么配合？ | `Replicator`、`WriteAggregator`、`ReadAggregator`、`VersionVector`、`ORSet`、`LWWRegister`、`DeltaPropagationSelector`、`PruningState` | `pekko-distributed-data` |
| [14 · Cluster Sharding 终极篇：Entity 路由、协调器、Rebalance、钝化与记住实体](14-cluster-sharding.md) | 前 13 篇的能力如何拼装成一个分布式有状态实体引擎？一条发往玩家 ID 的消息经过几跳才到达目标 Actor？分片迁移和内存钝化如何不丢消息？ | `ClusterSharding`、`ShardRegion`、`Shard`、`DDataShardCoordinator`、`LeastShardAllocationStrategy`、`EntityPassivationStrategy`、`RememberEntityStarterManager` | `pekko-cluster-sharding` |

---

## 阅读准备与环境建议

1. **配合 IDE 跳转阅读**：建议直接用 IntelliJ IDEA 或 VS Code 打开仓库根目录（Java 25），边读博客边点击相对链接跳转到对应 Java 源码。
2. **明确范围边界**：本系列只讨论 Tapio **真实已实现并对齐**的模块与能力；涉及未移植的上游模块（Typed、Persistence、Streams、Artery、LMDB `DurableStore`、Multi-DC、SSL/TLS 等）会在各篇对照表中如实注明。
3. **延伸参考**：
   - [Actor 源码移植记录](../../actor-porting.md)（维护者视角的逐批偏差审计与上游 commit 同步记录）
   - [`tapio-actor` 快速开始](../getting-started.md)（如果你还没亲手跑过第一个 Tapio Actor，建议先花 10 分钟过一遍）

---

[开始阅读：01 · 从 ActorSystem.create 开始 →](01-actorsystem-and-actor-tree.md)
