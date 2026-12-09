English | [简体中文](../zh-CN/getting-started.md) · [Documentation Index](README.md)

# Getting Started with `tapio-actor`

This guide walks you through building and running your first Java 25 actor application with `tapio-actor`. It covers `ActorSystem`, `AbstractActor`, `Props`, messaging patterns (`tell`, `ask`, `pipe`, `forward`), child actors and `become`, lifecycle hooks and `CoordinatedShutdown`, as well as basic HOCON configuration, logging, and virtual-thread execution.

---

## 1. Prerequisites and Installation

### Requirements

- **JDK 25**
- **Maven 3.9+**

### Install from Source

Tapio is in early development and not yet published to Maven Central. Clone the repository and install the modules to your local Maven repository (`~/.m2`):

```shell
git clone https://github.com/espen7/tapio.git
cd tapio
mvn -DskipTests install
```

Run `mvn test` if you want to verify the full test suite before installing.

### Add the Dependency to Your Application

Set the compiler release to Java 25 in your `pom.xml` and add `tapio-actor`:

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

  <!-- Optional: Tapio depends on slf4j-api only and bundles no logging backend.
       When enabling Slf4jLogger, add an SLF4J 2.x provider such as slf4j-simple or Logback. -->
  <dependency>
    <groupId>org.slf4j</groupId>
    <artifactId>slf4j-simple</artifactId>
    <version>2.0.20</version>
  </dependency>
</dependencies>
```

---

## 2. Core Concepts

Before writing code, keep four core abstractions in mind:

- **`ActorSystem`**: The top-level entry point and resource owner for an isolated actor runtime. It manages the actor hierarchy, Dispatchers, Mailboxes, Scheduler, and EventStream. Typically, one JVM process runs a single `ActorSystem`.
- **`ActorRef`**: An immutable handle to an actor. Callers **never** obtain a direct reference to the actor instance; all interaction happens by sending asynchronous messages (`tell` or `forward`) through `ActorRef`.
- **`AbstractActor` / `AbstractLoggingActor`**: Base classes for Java Classic Actors. You declare message handlers in `createReceive()` and override lifecycle hooks as needed. Because an actor processes at most one message at a time, its internal fields require no manual locking.
- **`Props`**: An immutable, shareable recipe describing how to construct an actor (`Props.create(...)`). Whenever the runtime creates or restarts an actor, it instantiates a fresh actor object from its `Props`.

### Local Actor Hierarchy

Every `ActorSystem` builds an actor path tree rooted at `/` (using the `tapio://` URI scheme):

```text
tapio://<system-name>/
├── user/         <-- Application top-level actors created via system.actorOf(...)
├── system/       <-- Internal system actors (loggers, guardian internals, etc.)
├── temp/         <-- Ephemeral PromiseActorRefs used by Patterns.ask(...)
└── deadLetters   <-- Destination for undeliverable messages and messages sent to stopped actors
```

> [!IMPORTANT]
> **Never instantiate an actor directly with `new`.**
> Actors must be constructed inside the `ActorCell` initialization stack. Calling `new MyActor()` directly throws `ActorInitializationException`. Always create actors via `system.actorOf(props, name)` or `getContext().actorOf(props, name)`.

---

## 3. Writing Your First Actor

Use Java `record` types for immutable message protocols and expose a static `props(...)` factory method on each actor class:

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

A few details to note:
1. `GreeterActor` extends `AbstractLoggingActor` so it can emit structured logs via `log()` to the system's `EventStream`. If you do not need built-in actor logging, extend `AbstractActor` directly.
2. `Props.create(...)` also supports no-arg constructors (`Props.create(MyActor.class)`) and constructor arguments (`Props.create(MyActor.class, arg1, arg2)`), though passing a typed `Creator` lambda (`() -> new GreeterActor(prefix)`) avoids reflection ambiguity.
3. `ActorSystem` implements `AutoCloseable`, and `close()` declares `throws Exception` (waiting up to `tapio.coordinated-shutdown.close-actor-system-timeout`, `60s` by default). Any `main` method using `try-with-resources` must declare `throws Exception`.

---

## 4. Messaging Patterns

### 4.1 `tell` (Fire-and-Forget)

The primary, lowest-overhead way to send a message asynchronously without blocking:

```java
// From outside an actor, when no reply is expected
greeter.tell(new GreeterActor.Greet("World"), ActorRef.noSender);

// From inside another actor, passing the current actor as sender
target.tell(new Work("job-1"), getSelf());
```

Note that `ActorRef.noSender` is a public static constant field, not a method.

### 4.2 `Patterns.ask` (Request-Reply)

Use `Patterns.ask` when external code or an asynchronous workflow needs a single reply as a `CompletionStage<Object>`:

```java
CompletionStage<Object> future =
        Patterns.ask(greeter, new GreeterActor.Greet("Alice"), Duration.ofSeconds(3));
```

- `Patterns.ask` spawns a temporary `PromiseActorRef` under `/temp` as the sender and cleans it up as soon as the first reply arrives or the timeout expires.
- Timeouts fail the returned stage with `AskTimeoutException`.
- If the target replies with `Status.Success(value)`, `ask` unwraps `value`; if it replies with `Status.Failure(cause)`, the returned stage fails with `cause`.

### 4.3 `Patterns.pipe` (Forwarding Async Results Safely Back to an Actor)

When an actor triggers an asynchronous operation (such as a database query, HTTP call, or nested `ask`), **never** mutate actor state or call `getSender()` inside a `CompletionStage` callback. Instead, route the result back through the actor's mailbox using `Patterns.pipe`:

```java
ActorRef replyTo = getSender(); // Capture on the actor thread before going async!
CompletionStage<String> asyncResult = fetchUserNameAsync(msg.userId());

Patterns.pipe(asyncResult, getContext().getDispatcher())
        .to(getSelf(), replyTo);
```

- On success, the non-`null` value is delivered directly as a message to the recipient.
- On failure, the exception is wrapped in `io.github.espen7.tapio.actor.Status.Failure` so the actor can match and handle it uniformly in `createReceive()`:

```java
receiveBuilder()
        .match(String.class, name -> { /* handle result */ })
        .match(Status.Failure.class, failure -> log().error(failure.cause(), "Async call failed"))
        .build();
```

### 4.4 `forward` (Preserving the Original Sender)

Routers and proxy actors can forward messages downstream while keeping the original sender intact:

```java
worker.forward(message, getContext());
```

When the downstream worker calls `getSender().tell(reply, getSelf())`, the reply goes directly back to the original requester.

---

## 5. Child Actors and Dynamic Behavior (`become`)

### 5.1 Creating and Inspecting Child Actors

Actors create supervised children via `getContext().actorOf(...)`, producing paths such as `tapio://app/user/parent/child`:

```java
ActorRef child = getContext().actorOf(WorkerActor.props(), "worker-1");

// Look up a direct child by name (returns Optional<ActorRef>)
getContext().findChild("worker-1").ifPresent(ref -> ref.tell(new Work(), getSelf()));

// Iterate over all direct children
for (ActorRef c : getContext().getChildren()) {
    c.tell(new Ping(), getSelf());
}
```

### 5.2 Switching Behavior with `become` / `unbecome`

Instead of maintaining mutable state flags and branching inside every handler, an actor can swap its active `Receive` using `getContext().become(...)`:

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

- `getContext().become(behavior)` replaces the current behavior (equivalent to `become(behavior, true)`).
- Calling `become(behavior, false)` pushes the new behavior onto a behavior stack so you can later revert with `getContext().unbecome()`.

---

## 6. Lifecycle, Stopping Actors, and Graceful Shutdown

### 6.1 Lifecycle Hooks

`Actor` exposes four overridable lifecycle callbacks:

| Hook | When It Runs | Default Behavior |
| --- | --- | --- |
| `preStart()` | After actor creation, before the first message is processed | No-op |
| `postStop()` | After the actor is permanently stopped (release sockets, handles, etc.) | No-op |
| `preRestart(Throwable reason, Optional<Object> message)` | Before replacing a failed actor instance | Unwatches and stops all children, then calls `postStop()` |
| `postRestart(Throwable reason)` | After the replacement actor instance is created | Calls `preStart()` |

### 6.2 Stopping Individual Actors

Choose among three common ways to stop an actor depending on your ordering needs:

1. **`getContext().stop(ref)` / `system.stop(ref)`**: Requests an asynchronous stop. If an actor stops itself, the current message finishes processing, remaining queued user messages are not dispatched, all children are stopped, and `postStop()` runs.
2. **`ref.tell(PoisonPill.getInstance(), ActorRef.noSender)`**: Enqueues `PoisonPill` like a normal message. Previously queued messages are processed first; the actor stops when it reaches `PoisonPill`.
3. **`Patterns.gracefulStop(ref, Duration.ofSeconds(5))`**: Sends `PoisonPill` (or a custom stop message) and returns a `CompletionStage<Boolean>` that completes with `true` once the actor terminates, or fails with `AskTimeoutException` on timeout.

### 6.3 Shutting Down `ActorSystem` and `CoordinatedShutdown`

- **Short-lived programs / examples**: Use `try (ActorSystem system = ActorSystem.create("app"))` to trigger shutdown and wait on exit.
- **Long-running services**: Call `CompletionStage<Terminated> done = system.terminate();` and await `done.toCompletableFuture().join()` (or observe `system.getWhenTerminated()`).
- **Phased shutdown (`CoordinatedShutdown`)**: When external resources must tear down in dependency order (e.g., drain requests before stopping internal pools), register tasks on `CoordinatedShutdown`:

```java
CoordinatedShutdown.get(system).addTask(
        CoordinatedShutdown.PhaseBeforeServiceUnbind,
        "flush-metrics",
        () -> {
            // Perform async cleanup and complete with Done
            return CompletableFuture.completedFuture(Done.done());
        });
```

By default, `tapio.coordinated-shutdown.run-by-actor-system-terminate = on` and `run-by-jvm-shutdown-hook = on`, so registered tasks execute whether triggered by `system.terminate()` or a JVM shutdown signal.

---

## 7. Basic Configuration and Logging

Tapio uses [Typesafe Config (HOCON)](https://github.com/lightbend/config) with `tapio.*` as the root namespace. `ActorSystem.create("app")` automatically loads `application.conf` from the classpath and falls back to each module's `reference.conf`.

### 7.1 Sample `application.conf`

Place the following in `src/main/resources/application.conf`:

```hocon
tapio {
  loglevel = "INFO"
  stdout-loglevel = "WARNING"

  # Bridge LogEvents to SLF4J (optional; defaults to built-in DefaultLogger writing to stdout)
  loggers = ["io.github.espen7.tapio.event.Slf4jLogger"]
  logging-filter = "io.github.espen7.tapio.event.DefaultLoggingFilter"

  actor {
    default-dispatcher {
      # Try Java 25 virtual threads (pick either option):
      # Option A: dedicated virtual-thread executor
      executor = "virtual-thread-executor"

      # Option B: keep fork-join-executor / thread-pool-executor with virtualize = on
      # executor = "fork-join-executor"
      # fork-join-executor {
      #   virtualize = on
      # }
    }
  }
}
```

### 7.2 Programmatic Configuration

In tests or dynamic setups, pass a custom `Config` layered on top of `ConfigFactory.load()`:

```java
Config custom = ConfigFactory.parseString("""
        tapio.loglevel = "DEBUG"
        tapio.actor.debug.unhandled = on
        """)
        .withFallback(ConfigFactory.load());

ActorSystem system = ActorSystem.create("app", custom);
```

> [!TIP]
> By default, `tapio.actor.default-dispatcher.executor` is `"default-executor"` (falling back to `"fork-join-executor"`). A dedicated guide covering `virtual-thread-executor`, `PinnedDispatcher`, mailbox types, and backpressure tuning is planned in the [Documentation Index](README.md).

---

## 8. Common Pitfalls

1. **Do not call `new MyActor()` directly**: Bypassing `actorOf` throws `ActorInitializationException`.
2. **Do not access `getSender()` or mutable fields inside async callbacks**: `getSender()` is only valid while handling the current message synchronously. Capture `ActorRef replyTo = getSender()` into a local variable first and use `Patterns.pipe` or `tell` to return results to the actor thread.
3. **Do not block the default dispatcher**: Avoid blocking I/O or `Thread.sleep` on the default `fork-join-executor`. Isolate blocking work on a dedicated dispatcher or use a virtual-thread executor.
4. **Actor naming rules**: Explicit actor names cannot start with `$` (reserved for generated names) and must be unique among siblings; otherwise `actorOf` throws `InvalidActorNameException`.
5. **Keep messages immutable**: Prefer Java `record`s or immutable value objects so messages can be shared safely across actors without data races.

---

## Next Steps

- Return to the [Documentation Index](README.md) to browse upcoming guides (Core Actor Mechanics, Dispatchers & Virtual Threads, Configuration & Logging, and distributed modules).
- If you are interested in runtime internals and Apache Pekko source mappings, see [Actor Source Porting Notes](../actor-porting.md).
