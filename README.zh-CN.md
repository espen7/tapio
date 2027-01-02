# Tapio

**面向高并发分布式系统的轻量级 Java 25 Actor 平台。**

[![Java 25](https://img.shields.io/badge/Java-25-orange.svg)](https://openjdk.org/projects/jdk/25/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Tapio 是对 Akka 2.6 和 Apache Pekko 背后的 Classic Actor 模型进行 Java 原生重写的项目。它以现代 Java 为基础，提供小型 runtime、面向虚拟线程的并发设计，以及面向游戏和其他高并发业务的精选分布式组件。

Tapio 希望做到易学、易嵌入，也方便 Java 开发者从公开 API 一直阅读到 runtime 实现。项目保留 Akka 生态中真正有用的部分，同时不把所有服务都需要的大量集成和抽象带进来。

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md)

## Akka、Pekko 与 Tapio

Akka 2.6 是 Classic Actor 模型的 API 和设计源流。Apache Pekko 是 Akka 在项目方向变化之后形成的 Apache-2.0 社区 fork 和延续项目。Tapio 是受这一脉络启发的独立 Java 实现：

- 保留 `ActorSystem`、`ActorRef`、Mailbox、supervision、EventStream 和 `ask` 等熟悉的 Actor 概念；
- 以 Java 25 API 为基础，面向现代并发设计 runtime，其中包括虚拟线程方向；
- 有意识地缩小范围，不追求完整复制 Akka 或 Pekko 的全部生态。

Tapio 与 Lightbend、Apache Pekko 项目没有隶属关系，也不是 Akka 或 Pekko 的二进制兼容替代品。

## 为什么选择 Tapio

- **Java 原生**：应用代码和 runtime 开发都不要求 Scala 工具链。
- **现代并发**：以 Java 25 为基线，把虚拟线程作为可扩展业务的核心方向。
- **小而聚焦**：只保留 Actor runtime 和实际服务需要的分布式组件。
- **源码易读**：清晰的 Java 实现和熟悉的 Classic Actor 模型，适合学习和源码分析。
- **面向高并发**：为游戏服务器、网关、仿真服务和其他有状态业务提供基础。

## 范围与状态

Tapio 目前处于早期开发阶段。第一个稳定版本发布前，公开 API 和配置仍可能调整。

| 领域 | 状态 |
| --- | --- |
| 本地 Classic Actor runtime | `tapio-actor` 已提供 |
| Actor 生命周期、Mailbox、supervision（含 guardian strategy 配置）、DeathWatch | `tapio-actor` 已提供 |
| PoisonPill、Kill、ReceiveTimeout、`watchWith` 和 restart 生命周期处理 | `tapio-actor` 已提供 |
| 普通 Dispatcher 生命周期、嵌套任务 batching、lazy executor 重建、inhabitants、空闲 shutdown | `tapio-actor` 已提供 |
| guardian 使用的 internal Dispatcher，以及为单个 Actor 提供专用线程的 PinnedDispatcher | `tapio-actor` 已提供 |
| 内置 `default-executor`、`fork-join-executor`、`thread-pool-executor` 与 `virtual-thread-executor`（含 `virtualize = on`）配置 | `tapio-actor` 已提供 |
| Dispatcher/Mailbox 的 Props 与部署绑定、无界/有界/双端/优先级/控制感知 mailbox | `tapio-actor` 已提供 |
| EventStream（订阅者终止时自动退订）、结构化日志、`LoggingReceive`、`LoggingFilter`、`log-config-on-start`、默认 logger 启动/关闭与动态级别、本地 ActorSelection、`ask`/`pipe`/`gracefulStop`/`BackoffSupervisor`/`CircuitBreaker`、`Timers`、`Stash`、`AbstractFSM`、`Extension`/`DynamicAccess`、一次性与周期调度 | `tapio-actor` 已提供 |
| Classic Remoting（Netty 4.2 TCP、Phi Accrual 失效检测、`RemoteWatcher`、序列化） | `tapio-remote` 已提供 |
| Cluster 成员管理、Gossip、可达性矩阵与 Split Brain Resolver（含 `IndirectlyConnected` 与 `LeaseMajority`） | `tapio-cluster` 已提供 |
| Cluster Singleton（含完整 HandOver 握手的 `ClusterSingletonManager` / `ClusterSingletonProxy`） | `tapio-cluster-tools` 已提供 |
| Distributed Data（`Replicator`、`ORSet`、`LWWRegister`、`VersionVector`、按角色隔离） | `tapio-distributed-data` 已提供 |
| Cluster Sharding（`ddata` 模式、`ClusterShardingGuardian`、`LeastShard`/`ConsistentHashing`/`External` 策略、`EntityPassivationStrategy`、`ClusterShardingHealthCheck`、`remember-entities`） | `tapio-cluster-sharding` 已提供 |
| 分布式租约 SPI（`Lease`、`LeaseProvider`、SBR `lease-majority`、Singleton/Sharding `use-lease`） | `tapio-coordination` 已提供 |
| 服务发现（`config`、`aggregate`） | `tapio-discovery` 已提供 |
| Kubernetes 集群发现与 Bootstrap（`pekko-management`） | 计划中 |

「已提供」表示对应 runtime 契约已有实现并有 Tapio 测试覆盖。这不代表与 Pekko 全量源码一致，也不代表已通过 Pekko 完整测试套件。affinity/自定义 executor 仍未完成。

当前范围不包含完整的 Akka/Pekko 生态：**Typed Actor（Pekko Typed）、Persistence、Streams、Artery、Routing 与 I/O 明确不迁移**，同时不包含无关的企业集成。只有直接服务于 Actor 平台和目标业务的组件，才会进入后续范围。

## 快速开始

### 环境要求

- JDK 25
- Maven 3.9 或更新版本

### 从源码构建

```shell
git clone https://github.com/espen7/tapio.git
cd tapio
mvn test
```

不运行测试直接打包 Actor 模块：

```shell
mvn -DskipTests package
```

### 最小 Actor 示例

```java
import io.github.espen7.tapio.actor.AbstractActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.pattern.Patterns;

import java.time.Duration;

public final class EchoActor extends AbstractActor {
    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(String.class, message -> getSender().tell(message, getSelf()))
                .build();
    }

    public static void main(String[] args) throws Exception {
        try (ActorSystem system = ActorSystem.create("example")) {
            ActorRef echo = system.actorOf(Props.create(EchoActor.class), "echo");
            Object reply = Patterns.ask(echo, "hello", Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .join();
            System.out.println(reply);
        }
    }
}
```

当前仓库从源码构建。首个版本发布后，README 会补充正式的依赖坐标。

## 使用文档

- [中文文档目录](docs/zh-CN/README.md) · [Documentation Index (English)](docs/en/README.md)
- [`tapio-actor` 快速开始](docs/zh-CN/getting-started.md) · [Getting Started with `tapio-actor`](docs/en/getting-started.md)
- [Tapio 源码阅读指南（14 篇博客系列 · 兼 Pekko Classic 导读）](docs/zh-CN/source-guide/README.md)
- [Actor 源码移植记录](docs/actor-porting.md)（维护者参考，记录与 Apache Pekko 基线的源码对照关系）

## 架构

本地 Actor 树从根 guardian（`/`）开始。它的 `/user` 和 `/system` 子 Actor 分别监督应用 Actor 和系统 Actor。根引用还会解析用于临时引用的 `/temp`，以及接收无法投递消息的 `/deadLetters`。

`ActorSystem` 和 `ActorContext` 实现 `ActorRefFactory`，支持命名和自动命名的 Actor 创建、本地 ActorSelection 以及异步 stop。通过系统挂载的 Actor 会先缓冲消息，直到 guardian 激活其 mailbox。

```text
tapio/
├── tapio-actor/             # 本地 Classic Actor runtime、Dispatcher、Mailbox、EventStream、序列化、交互模式
├── tapio-coordination/      # 分布式租约 SPI（Lease）
├── tapio-discovery/         # 服务发现（config、aggregate）
├── tapio-remote/            # Classic Remoting（Netty 4.2 TCP、Phi Accrual 失效检测、RemoteWatcher）
├── tapio-cluster/           # Cluster 成员管理、Gossip、可达性矩阵、Split Brain Resolver
├── tapio-cluster-tools/     # Cluster Singleton（ClusterSingletonManager / ClusterSingletonProxy）
├── tapio-distributed-data/  # CRDT Replicator（ORSet、LWWRegister、VersionVector）
└── tapio-cluster-sharding/  # Cluster Sharding（ddata 模式、分配策略、Passivation、remember-entities）
```

`tapio-actor` 提供本地 runtime 核心，其余分布式模块围绕同一套 Classic Actor 模型叠加 Remoting、Cluster、Distributed Data、Sharding、Coordination 与 Discovery 能力。

## 配置与日志

`ActorSystem.create(name)` 会加载 `application.conf` 和模块的 `reference.conf` 默认值。runtime 通过 `ActorSystem` 提供命名 Dispatcher 查找、guardian 使用的 internal Dispatcher、PinnedDispatcher 配置、内置 fork-join/thread-pool executor 配置、共享线程工厂、Scheduler 设置、协调关闭、dead-letter 日志和结构化事件。

日志系统先安装同步 stdout logger，再按 `tapio.loggers` 在 `tapio.loggers-dispatcher` 上创建 logger Actor，并通过有上限的 `tapio.logger-startup-timeout` 握手确认初始化。logger 名称按系统使用单调递增 ID，重复配置同一个 logger class 也不会重名。默认值分别为 `DefaultLogger`、默认 Dispatcher 和 `5s`；`tapio.stdout-loglevel` 默认 `WARNING`，`tapio.loglevel` 控制已配置 logger 的级别。`EventStream.setLogLevel` 会调整其级别订阅；termination hooks 完成后，关闭流程先退订再停止 logger。默认 logger mailbox 会在终止前把满足级别的队列事件刷到 stdout。

Tapio 只依赖 `slf4j-api`，不捆绑 provider。如需桥接到 SLF4J，请显式配置 `tapio.loggers = ["io.github.espen7.tapio.event.Slf4jLogger"]`，并选择 Logback、Log4j2、SLF4J Simple 或 JUL provider。桥接层使用 logger mailbox，按 marker 属性、Pekko 元数据、事件 MDC 的顺序写入，保留原始消息文本，并在每次调用后清空 MDC。系统 UID 惰性解析，不可用时暂不写入 MDC；stdout 和 SLF4J logger 的时间格式均保留子类覆盖入口。

详细配置说明和源码设计记录见 [docs/actor-porting.md](docs/actor-porting.md)。

## 路线图

1. 完善中英文使用文档（优先 `tapio-actor` 本地核心，随后覆盖 Remoting、Cluster、Sharding 与 Distributed Data）。
2. 添加基于 Kubernetes 的集群发现与 Bootstrap（对应 `pekko-management`）。
3. 为 `tapio-remote` 增加独立的控制 TCP 连接通道，将心跳与系统控制消息和普通业务数据流物理隔离，在不引入 Streams/Artery 的前提下解决单连接队头阻塞问题。
4. 在真实高并发负载下验证并基准测试 Java 25 与虚拟线程执行模型。
5. 稳定公开 API 与配置契约，发布首个 Maven 正式版本。

## 参与贡献

欢迎提交 Issue 和 Pull Request。较大的 API 或 runtime 改动建议先开 Issue，先讨论行为和兼容性影响。新增 runtime 行为应包含精简的 JUnit 5 覆盖；公共契约发生变化时，也请同步更新文档。

## 源码渊源与许可证

Tapio 使用 [Apache License 2.0](LICENSE) 发布。Actor runtime 遵循 Classic Actor 语义，并以 Apache Pekko 作为实现参考。源码映射、Java 适配说明和适用的上游 NOTICE 记录在 [docs/actor-porting.md](docs/actor-porting.md) 以及源码头部。

Tapio 是独立项目，与 Lightbend、Akka 或 Apache Pekko 没有背书或隶属关系。
