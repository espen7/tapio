English | [简体中文](../zh-CN/README.md)

# Tapio Documentation

Tapio is a lightweight Java 25 Classic Actor platform. This directory provides bilingual developer documentation organized by learning path: starting with the local `tapio-actor` runtime, followed by distributed and cluster modules such as Remoting, Cluster, Distributed Data, and Cluster Sharding.

> [!NOTE]
> Tapio is in early development. Public APIs and configuration keys may change before the first stable release.

## Guide Index

### Local Actor Runtime (`tapio-actor`)

| Guide | Overview | Status |
| --- | --- | --- |
| [Getting Started](getting-started.md) | Prerequisites, Maven setup, `ActorSystem`, `AbstractActor`, `Props`, `tell` / `ask` / `pipe` / `forward`, child actors & `become`, lifecycle & `CoordinatedShutdown`, basic HOCON configuration, logging, and virtual threads | Available |
| Core Actor Mechanics | Lifecycle & restart hooks, Supervision strategies, DeathWatch / `watchWith`, `ActorSelection`, `Timers`, `Stash`, `AbstractFSM`, `BackoffSupervisor`, and `CircuitBreaker` | Planned |
| Dispatchers, Mailboxes, and Virtual Threads | `Dispatcher` / `PinnedDispatcher` / `internal-dispatcher`, `fork-join-executor` / `thread-pool-executor` / `virtual-thread-executor`, `virtualize = on`, and mailbox selection | Planned |
| Configuration and Logging | HOCON configuration loading, `tapio.*` conventions, `DefaultLogger` & `Slf4jLogger` (with MDC), dead letters, and debug flags | Planned |

### Distributed and Cluster Modules (Planned)

| Topic | Module | Status |
| --- | --- | --- |
| Remoting and Serialization | `tapio-remote` | Planned |
| Cluster Membership and Split Brain Resolver | `tapio-cluster` | Planned |
| Cluster Singleton | `tapio-cluster-tools` | Planned |
| Distributed Data (CRDTs) | `tapio-distributed-data` | Planned |
| Cluster Sharding | `tapio-cluster-sharding` | Planned |
| Coordination (Lease SPI) and Service Discovery | `tapio-coordination`, `tapio-discovery` | Planned |

## Maintainer Reference

- [Actor Source Porting Notes](../actor-porting.md): records source-level mappings against the Apache Pekko baseline (commit `d7e421a2d03c1e5d8f52efa33c1137308dd8963e`), Java adaptation notes, and per-batch verification status. This document is intended for maintainers and contributors rather than end users.
- Repository overview: [English README](../../README.md) | [简体中文 README](../../README.zh-CN.md).
