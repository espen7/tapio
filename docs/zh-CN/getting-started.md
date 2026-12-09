[English](../en/getting-started.md) | 简体中文 · [返回文档目录](README.md)

# `tapio-actor` 快速开始

本指南带你从零构建并运行第一个基于 `tapio-actor` 的 Java 25 Actor 应用，覆盖 `ActorSystem`、`AbstractActor`、`Props`、常见消息交互模式、父子层级与 `become` 状态切换、生命周期与优雅关闭，以及基础 HOCON 配置和虚拟线程启用方式。

---

## 1. 环境要求与安装

### 环境要求

- **JDK 25**
- **Maven 3.9+**

### 从源码安装到本地 Maven 仓库

Tapio 当前处于开发阶段，尚未发布到 Maven Central。请先克隆仓库并安装到本地仓库（`~/.m2`）：

```shell
git clone https://github.com/espen7/tapio.git
cd tapio
mvn -DskipTests install
```

如需先跑完整测试套件，可执行 `mvn test`。

### 在业务项目中引入依赖

在你的 `pom.xml` 中将编译目标设为 Java 25，并引入 `tapio-actor`：

```xml
<properties>
  <maven.compiler.release>25</maven.compiler.release>
  <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
</properties>

<dependencies>
  <dependency>
    <groupId>io.github.espen7.tapio</groupId>
    <artifactId>tapio-actor</artifactId>
    <version>0.1.0-SNAPSHOT</version>
  </dependency>

  <!-- 可选：Tapio 仅依赖 slf4j-api，不捆绑日志实现。
       如果配置了 Slf4jLogger，请按需引入一个 SLF4J 2.x provider（如 slf4j-simple 或 Logback）。 -->
  <dependency>
    <groupId>org.slf4j</groupId>
    <artifactId>slf4j-simple</artifactId>
    <version>2.0.20</version>
  </dependency>
</dependencies>
```

---

## 2. 核心概念速览

在编写代码前，先建立 4 个核心心智模型：

- **`ActorSystem`**：独立 Actor runtime 的顶层入口与资源所有者，负责管理 Actor 层级树、Dispatcher、Mailbox、Scheduler 与 EventStream。一个 JVM 进程通常只创建一个 `ActorSystem`。
- **`ActorRef`**：Actor 的不可变外部引用。调用方**永远不会**直接拿到 Actor 实例本身，只能通过 `ActorRef` 异步发送消息（`tell`）或转发消息（`forward`）。
- **`AbstractActor` / `AbstractLoggingActor`**：Java Classic Actor 的基类。你在其中声明消息匹配逻辑（`createReceive()`）和生命周期钩子；同一个 Actor 同一时刻最多只处理一条消息，因此内部字段无需手动加锁。
- **`Props`**：不可变、可共享的 Actor 创建配方，保存目标 Actor 类与构造参数/工厂逻辑（例如 `Props.create(...)`）。每次创建或重启 Actor 时，runtime 都会通过 `Props` 实例化新的 Actor 对象。

### 本地 Actor 路径树

每个 `ActorSystem` 启动后都会建立一棵以 `/` 为根节点的路径树（scheme 为 `tapio://`）：

```text
tapio://<system-name>/
├── user/         <-- 通过 system.actorOf(...) 创建的所有应用级顶层 Actor
├── system/       <-- 系统级内部 Actor（如 logger、guardian 相关组件）
├── temp/         <-- Patterns.ask(...) 等模式使用的临时 PromiseActorRef
└── deadLetters   <-- 无法投递或目标已终止的消息去向
```

> [!IMPORTANT]
> **不要直接 `new` Actor 实例。**
> Actor 只能在 `ActorCell` 初始化栈内构造；在外部直接调用 `new MyActor()` 会抛出 `ActorInitializationException`。请始终使用 `system.actorOf(props, name)` 或 `getContext().actorOf(props, name)`。

---

## 3. 编写第一个 Actor

推荐结合 Java `record` 定义清晰、不可变的消息协议，并在 Actor 类上提供一个静态 `props(...)` 工厂方法封装构造参数：

```java
import io.github.espen7.tapio.actor.AbstractLoggingActor;
import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Props;
import io.github.espen7.tapio.pattern.Patterns;

import java.time.Duration;

public final class GreeterActor extends AbstractLoggingActor {

    public record Greet(String who) {}
    public record Greeting(String message) {}

    private final String prefix;

    private GreeterActor(String prefix) {
        this.prefix = prefix;
    }

    public static Props props(String prefix) {
        return Props.create(GreeterActor.class, () -> new GreeterActor(prefix));
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Greet.class, msg -> {
                    String text = prefix + ", " + msg.who() + "!";
                    log().info("Greeting {}", msg.who());
                    getSender().tell(new Greeting(text), getSelf());
                })
                .build();
    }

    public static void main(String[] args) throws Exception {
        try (ActorSystem system = ActorSystem.create("hello-tapio")) {
            ActorRef greeter = system.actorOf(GreeterActor.props("Hello"), "greeter");

            Object reply = Patterns.ask(greeter, new Greet("Tapio"), Duration.ofSeconds(2))
                    .toCompletableFuture()
                    .join();

            System.out.println(reply); // Greeting[message=Hello, Tapio!]
        }
    }
}
```

几点说明：
1. `GreeterActor` 继承了 `AbstractLoggingActor`，因此可以直接调用 `log()` 将日志发送到系统的 `EventStream`。如果不需要内置日志门面，直接继承 `AbstractActor` 即可。
2. `Props.create(...)` 还支持无参构造 `Props.create(MyActor.class)` 和反射传参 `Props.create(MyActor.class, arg1, arg2)`；使用带类型检查的 `Creator` lambda（如上例 `() -> new GreeterActor(prefix)`）通常更直观、安全。
3. `ActorSystem` 实现了 `AutoCloseable`，其 `close()` 方法签名声明了 `throws Exception`（实际会等待 `tapio.coordinated-shutdown.close-actor-system-timeout`，默认 `60s`），因此使用 `try-with-resources` 的 `main` 方法需要声明 `throws Exception`。

---

## 4. 消息交互模式

### 4.1 `tell`（Fire-and-Forget）

最常见、开销最低的通信方式，消息异步入队后立即返回：

```java
// 从 Actor 外部发送，不关心回复
greeter.tell(new GreeterActor.Greet("World"), ActorRef.noSender);

// 从另一个 Actor 内部发送，把当前 Actor 作为 sender
target.tell(new Work("job-1"), getSelf());
```

注意：在 Tapio 中 `ActorRef.noSender` 是公共常量字段（值等效于未指定发送者），不是方法。

### 4.2 `Patterns.ask`（请求-响应）

当你需要在 Actor 外部或异步流程中等待单次回复时，使用 `Patterns.ask`：

```java
CompletionStage<Object> future =
        Patterns.ask(greeter, new GreeterActor.Greet("Alice"), Duration.ofSeconds(3));
```

- `Patterns.ask` 会创建一个一次性的临时 `PromiseActorRef` 作为 `sender`，收到首条回复或超时后立即清理。
- 超时会以 `AskTimeoutException` 完成失败。
- 若对方回复的是 `Status.Success(value)`，`ask` 会自动解包成 `value`；若回复的是 `Status.Failure(cause)`，返回的 `CompletionStage` 会以 `cause` 失败。

### 4.3 `Patterns.pipe`（将异步结果安全回传给 Actor）

在 Actor 内部触发异步任务（如数据库查询、HTTP 调用或另一个 `ask`）时，**不要**直接在 `CompletionStage` 回调里修改 Actor 状态或调用 `getSender()`。应当使用 `Patterns.pipe` 将结果重新投递回 Actor 邮箱：

```java
ActorRef replyTo = getSender(); // 必须在消息处理线程内提前捕获！
CompletionStage<String> asyncResult = fetchUserNameAsync(msg.userId());

Patterns.pipe(asyncResult, getContext().getDispatcher())
        .to(getSelf(), replyTo);
```

- 成功时，`asyncResult` 的返回值会直接作为消息发送给目标 Actor（值为 `null` 时不投递）。
- 失败时，异常会被自动包装为 `io.github.espen7.tapio.actor.Status.Failure` 投递给目标 Actor，方便在 `createReceive()` 中统一匹配处理：

```java
receiveBuilder()
        .match(String.class, name -> { /* 正常结果 */ })
        .match(Status.Failure.class, failure -> log().error(failure.cause(), "Async call failed"))
        .build();
```

### 4.4 `forward`（保留原始发送者转发）

代理或路由型 Actor 可以使用 `forward` 将消息转发给下游，同时保留原始的 `sender`：

```java
worker.forward(message, getContext());
```

下游 Actor 调用 `getSender().tell(reply, getSelf())` 时，回复会直接回到最初的请求方。

---

## 5. 父子层级与动态行为切换

### 5.1 创建与访问子 Actor

Actor 可以通过 `getContext().actorOf(...)` 创建受自己监督的子 Actor，子路径形如 `tapio://app/user/parent/child`：

```java
ActorRef child = getContext().actorOf(WorkerActor.props(), "worker-1");

// 按名称查找已有子 Actor（返回 Optional<ActorRef>）
getContext().findChild("worker-1").ifPresent(ref -> ref.tell(new Work(), getSelf()));

// 遍历所有子 Actor
for (ActorRef c : getContext().getChildren()) {
    c.tell(new Ping(), getSelf());
}
```

### 5.2 使用 `become` / `unbecome` 切换行为

Actor 可以通过 `getContext().become(...)` 在不同状态下切换不同的 `Receive`，避免在代码里堆砌 `if/else` 状态标志：

```java
public final class GateActor extends AbstractActor {
    public record Open() {}
    public record Close() {}
    public record Pass(String user) {}

    private final Receive closedBehavior;
    private final Receive openBehavior;

    public GateActor() {
        this.closedBehavior = receiveBuilder()
                .match(Open.class, msg -> getContext().become(openBehavior))
                .match(Pass.class, msg -> getSender().tell("DENIED:" + msg.user(), getSelf()))
                .build();

        this.openBehavior = receiveBuilder()
                .match(Close.class, msg -> getContext().become(closedBehavior))
                .match(Pass.class, msg -> getSender().tell("ALLOWED:" + msg.user(), getSelf()))
                .build();
    }

    @Override
    public Receive createReceive() {
        return closedBehavior;
    }
}
```

- `getContext().become(behavior)` 默认替换当前行为（等价于 `become(behavior, true)`）。
- 传入 `become(behavior, false)` 会将新行为压栈，之后可通过 `getContext().unbecome()` 弹回上一个行为。

---

## 6. 生命周期、停止与优雅关闭

### 6.1 生命周期钩子

`Actor` 提供了 4 个可覆写的生命周期钩子：

| 钩子方法 | 触发时机 | 默认行为 |
| --- | --- | --- |
| `preStart()` | Actor 启动后、处理首条消息前 | 空实现 |
| `postStop()` | Actor 永久停止后（用于释放连接、句柄等资源） | 空实现 |
| `preRestart(Throwable reason, Optional<Object> message)` | Actor 处理消息异常准备重启前 | 解除并停止所有子 Actor，然后调用 `postStop()` |
| `postRestart(Throwable reason)` | 新 Actor 实例创建完成后 | 调用 `preStart()` |

### 6.2 停止单个 Actor

停止 Actor 有三种常用方式，语义不同：

1. **`getContext().stop(ref)` / `system.stop(ref)`**：发出异步停止信号。如果停止自身，当前正在处理的消息会执行完，邮箱中尚未处理的后续消息不再继续投递，随后触发 `postStop()` 并停止所有子 Actor。
2. **`ref.tell(PoisonPill.getInstance(), ActorRef.noSender)`**：将 `PoisonPill` 放入普通邮箱队列末尾。排在它之前的消息会先处理完，处理到 `PoisonPill` 时 Actor 停止。
3. **`Patterns.gracefulStop(ref, Duration.ofSeconds(5))`**：内部发送 `PoisonPill`（或自定义停止消息），并返回 `CompletionStage<Boolean>`，在目标 Actor 完全终止后完成为 `true`，超时则以 `AskTimeoutException` 失败。

### 6.3 关闭 `ActorSystem` 与 `CoordinatedShutdown`

- **快速关闭 / 示例脚本**：使用 `try (ActorSystem system = ActorSystem.create("app"))`，退出块时会自动触发关闭并等待完成。
- **异步关闭 / 长期运行服务**：调用 `CompletionStage<Terminated> done = system.terminate();`，需要阻塞等待时可调用 `done.toCompletableFuture().join()`（也可通过 `system.getWhenTerminated()` 获取同一 stage）。
- **有序分阶段关闭（`CoordinatedShutdown`）**：需要按依赖顺序释放外部资源（如先摘除流量、等待在途请求完成、再关闭线程池）时，向 `CoordinatedShutdown` 注册任务：

```java
CoordinatedShutdown.get(system).addTask(
        CoordinatedShutdown.PhaseBeforeServiceUnbind,
        "flush-metrics",
        () -> {
            // 执行异步清理后返回 Done
            return CompletableFuture.completedFuture(Done.done());
        });
```

默认配置下，`tapio.coordinated-shutdown.run-by-actor-system-terminate = on` 且 `run-by-jvm-shutdown-hook = on`，因此无论调用 `system.terminate()` 还是收到 JVM 退出信号，注册的任务都会按阶段图执行。

---

## 7. 基础配置与日志

Tapio 使用 [Typesafe Config (HOCON)](https://github.com/lightbend/config) 进行配置，根配置键统一为 `tapio.*`。`ActorSystem.create("app")` 会自动加载类路径下的 `application.conf`，并用各模块的 `reference.conf` 补全默认值。

### 7.1 `application.conf` 示例

在 `src/main/resources/application.conf` 中放入：

```hocon
tapio {
  loglevel = "INFO"
  stdout-loglevel = "WARNING"

  # 将事件日志桥接到 SLF4J（可选；不配置时使用内置 DefaultLogger 输出到 stdout）
  loggers = ["io.github.espen7.tapio.event.Slf4jLogger"]
  logging-filter = "io.github.espen7.tapio.event.DefaultLoggingFilter"

  actor {
    default-dispatcher {
      # 体验 Java 25 虚拟线程执行器（任选其一）：
      # 方式 A：直接使用虚拟线程执行器
      executor = "virtual-thread-executor"

      # 方式 B：保留 fork-join-executor / thread-pool-executor 的同时开启 virtualize = on
      # executor = "fork-join-executor"
      # fork-join-executor {
      #   virtualize = on
      # }
    }
  }
}
```

### 7.2 编程式传入配置

在测试或需要动态覆盖配置时，可以直接构造 `Config` 并显式合并默认配置：

```java
Config custom = ConfigFactory.parseString("""
        tapio.loglevel = "DEBUG"
        tapio.actor.debug.unhandled = on
        """)
        .withFallback(ConfigFactory.load());

ActorSystem system = ActorSystem.create("app", custom);
```

> [!TIP]
> 默认 `tapio.actor.default-dispatcher.executor` 为 `"default-executor"`（回退到 `"fork-join-executor"`）。关于 `virtual-thread-executor`、`PinnedDispatcher`、Mailbox 容量与背压策略的完整选型，请留意后续《Dispatcher、Mailbox 与虚拟线程》专题文档。

---

## 8. 常见注意事项

1. **不要直接 `new` Actor**：绕过 `actorOf` 直接实例化会抛出 `ActorInitializationException`。
2. **不要在异步回调中访问 `getSender()` 或 Actor 可变字段**：`getSender()` 仅在消息处理的同步调用栈内有效；向 `CompletionStage` 传递上下文时，先用局部变量保存 `ActorRef replyTo = getSender()`，再通过 `Patterns.pipe` 或 `tell` 回到 Actor 线程。
3. **禁止阻塞默认 Dispatcher**：不要在默认 `fork-join-executor` 上直接执行长时间阻塞 I/O 或 `Thread.sleep`；若确有阻塞调用，请隔离到专门配置的 Dispatcher 或使用虚拟线程执行器。
4. **Actor 名称约束**：手动命名不能以 `$` 开头（`$` 前缀保留给自动生成的匿名名称），且同一父 Actor 下不能重名，否则抛出 `InvalidActorNameException`。
5. **保持消息不可变**：建议使用 Java `record` 或不可变值对象作为消息，避免多个 Actor 共享可变状态导致数据竞争。

---

## 下一步

- 返回 [文档目录](README.md) 查看后续规划主题（Actor 核心机制、Dispatcher 与虚拟线程、配置与日志，以及 Remoting / Cluster / Sharding 指南）。
- 如果你关注 runtime 内部实现与 Apache Pekko 的源码对照细节，可阅读 [Actor 源码移植记录](../actor-porting.md)。
