[English](../en/README.md) | 简体中文

# Tapio 使用文档

Tapio 是一个基于 Java 25 的轻量级 Classic Actor 平台。本目录提供面向应用开发者的中英文使用指南，所有文档按模块与上手路径组织：优先覆盖本地 `tapio-actor` 核心能力，随后逐步补充 Remoting、Cluster、Distributed Data、Cluster Sharding 等分布式模块。

> [!NOTE]
> Tapio 仍处于早期开发阶段，首个稳定版本发布前，部分公开 API 与配置项仍可能调整。

## 文档导航

### 本地 Actor Runtime（`tapio-actor`）

| 文档 | 内容概览 | 状态 |
| --- | --- | --- |
| [快速开始](getting-started.md) | 环境要求、Maven 依赖、`ActorSystem`、`AbstractActor`、`Props`、`tell` / `ask` / `pipe` / `forward`、子 Actor 与 `become`、生命周期与 `CoordinatedShutdown`、基础 HOCON 配置与日志/虚拟线程体验 | 已提供 |
| Actor 核心机制 | 生命周期与重启钩子、Supervision 策略、DeathWatch / `watchWith`、`ActorSelection`、`Timers`、`Stash`、`AbstractFSM`、`BackoffSupervisor` 与 `CircuitBreaker` | 计划中 |
| Dispatcher、Mailbox 与虚拟线程 | `Dispatcher` / `PinnedDispatcher` / `internal-dispatcher`、`fork-join-executor` / `thread-pool-executor` / `virtual-thread-executor`、`virtualize = on` 与 Mailbox 选型 | 计划中 |
| 配置与日志 | HOCON 配置加载、`tapio.*` 配置约定、`DefaultLogger` 与 `Slf4jLogger`（含 MDC）、DeadLetter 与调试开关 | 计划中 |

### 分布式与集群模块（后续规划）

| 文档主题 | 对应模块 | 状态 |
| --- | --- | --- |
| Remoting 与序列化 | `tapio-remote` | 计划中 |
| Cluster 成员管理与 Split Brain Resolver | `tapio-cluster` | 计划中 |
| Cluster Singleton | `tapio-cluster-tools` | 计划中 |
| Distributed Data（CRDT） | `tapio-distributed-data` | 计划中 |
| Cluster Sharding | `tapio-cluster-sharding` | 计划中 |
| Coordination（Lease SPI）与 Service Discovery | `tapio-coordination`、`tapio-discovery` | 计划中 |

## 源码阅读指南（兼 Apache Pekko Classic 导读）

- [Tapio 源码阅读指南（14 篇博客系列总目录）](source-guide/README.md)：基于 Java 25 源码，从 `ActorSystem.create` 一路读到 `Cluster Sharding`，每篇均附 Mermaid 状态/流程图、核心源码骨架解读与 Apache Pekko 上游（基线 `77c49de966`）对照表。

## 维护者参考

- [Actor 源码移植记录](../actor-porting.md)：记录与 Apache Pekko 基线（commit `77c49de966`）的源码映射、Java 适配说明与测试对账状态。该文档面向贡献者与维护者，而非应用使用手册。
- 仓库总览见 [中文 README](../../README.zh-CN.md) 与 [English README](../../README.md)。
