[返回总目录](README.md) | [上一篇：07 · 走向分布式的三块基石](07-serialization-coordination-and-discovery.md) | [下一篇：09 · Classic Remoting（下）](09-remoting-endpoint-and-failure-detection.md)

# 08 · Classic Remoting（上）：Netty 传输层、协议状态机与线协议编解码

在本地 Classic Actor 模型里，一次 `target.tell(msg, sender)` 不过是一次内存引用调用：把 `Envelope` 丢进目标 Actor 的 `Mailbox`，再交给 `Dispatcher` 调度。一旦 `target` 位于另一台机器上，这套“位置透明（Location Transparency）”的承诺该怎么兑现？网络帧的粘包拆包、TCP 连接建立前的并发写入、跨节点握手与隔离 UID 校验、以及 `ActorRef`/`SystemMessage`/`DaemonMsgCreate` 这些内核对象如何变成字节流——这些正是 Classic Remoting 传输与协议层要解决的核心问题。

## 带着问题读源码

在展开源码之前，先带着三个直击本质的问题出发：

1. **业务代码只调用 `actorRef.tell(...)`，Tapio 是如何在不侵入 `ActorCell` 的前提下，无缝把本地投递切换成网络发送的？**
2. **Netty 的 IO 线程是异步回调驱动的，而握手、超时、重试、背压和心跳又是典型有状态流程，Tapio 如何把两者优雅地隔离成“纯异步传输 + Actor FSM 状态机”？**
3. **没有引入 `protoc` 代码生成的 Tapio，是怎样设计 PDU 线协议帧格式与五大内置序列化器的？它在安全边界（`UntrustedMode`、`allowed-classes`）上做了哪些防线？**

---

## 一、无缝替换：RemoteActorRefProvider、RemoteActorRef 与 RemoteDaemon

Tapio 与 Apache Pekko Classic 一样，通过配置项替换 `ActorRefProvider` 来打开远程能力，而不改动任何 Actor 内部调度代码。

### 1.1 `RemoteActorRefProvider` 的“组合 + 截获”策略

打开 [RemoteActorRefProvider.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteActorRefProvider.java)，你会发现它并没有重写本地 Actor 树，而是**内部组合了一个 `LocalActorRefProvider local`**，只在跨节点边界处接管控制权：

- **`init(ActorSystemImpl sys)` 的启动序**：
  1. 先调用 `local.init(sys)` 启动本地 `/`, `/user`, `/system` 三棵 guardian 树。
  2. 构造 [Remoting.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/Remoting.java) 实例（它会立刻创建 `/system/transports` 下的 `TransportSupervisor`）。
  3. 创建本地 `RemoteDaemon` 并通过 `local.registerExtraNames(Map.of("remote", remoteDaemon))` 挂载到根路径 `/remote` 下。注意这一步发生在 `remoting.start()` **之前**，确保端口一旦开始 accept 连接，入站的远程部署消息就有去处。
  4. 调用 `remoting.start()` 同步等待监听绑定与 `EndpointManager` 启动完成。
  5. 当 `system.settings().HasCluster || remoteSettings.UseUnsafeRemoteFeaturesWithoutCluster` 为真时，创建 `RemoteWatcher`（`/system/remote-watcher`）。
  6. 向 `local.systemGuardian()` 注册 `MinimalTerminator` 作为 termination hook，确保优雅停机时先排空 `RemoteDaemon` 管理的远程子 Actor，再执行 `remoting.shutdown()`。

- **`resolveActorRef(ActorPath path)` 与 `resolveActorRefWithLocalAddress(...)`**：
  按地址归属二分：命中本机地址（`hasAddress(path.address())`）时委托给 `local` 或 `remoteDaemon`；命中远端地址时直接返回一个轻量的 [RemoteActorRef.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteActorRef.java)。

### 1.2 `RemoteActorRef`：把 `tell` 和 `sendSystemMessage` 路由到网络

`RemoteActorRef` 继承自 `MinimalActorRef`，它没有 `ActorCell`，也没有 `Mailbox`。每次业务发送都直接穿透到 `RemoteTransport.send`：

```java
// 摘自 RemoteActorRef.java
@Override
public void tell(Object message, ActorRef sender) {
    if (message == null) {
        throw new InvalidMessageException("Message is null");
    }
    try {
        remote.send(message, sender, this);
    } catch (Throwable error) {
        handleException(error, message, sender);
    }
}
```

而在 `sendSystemMessage` 中，它多了一层关键拦截：**如果消息是 `Watch` 或 `Unwatch`，且 `isWatchIntercepted(watchee, watcher)` 返回 `true`（即本地存在 `RemoteWatcher` 且观察者不是 `RemoteWatcher` 自己），它不会直接把 `Watch` 发到对端，而是转投给本地的 `RemoteWatcher`（`WatchRemote` / `UnwatchRemote`）**，由后者统一做集群级或节点级心跳探测与 DeathWatch 代理。这也是为什么在集群模式下跨节点 Watch 不会为每个 Actor 对建立独立心跳。

当发送过程抛出异常时，`handleException` 会严格区分：`InterruptedException` 发布 `Error` 日志、转投 `deadLetters` 并恢复线程中断标志；其他 `NonFatal` 异常发布 `Error` 并转投 `deadLetters`；致命错误则通过 `ActorCell.throwUnchecked` 原样向外传播。

### 1.3 `RemoteDaemon` 与远程部署安全阀（`UntrustedMode`）

当我们在配置中对某个路径使用 `RemoteScope(node)` 时，`RemoteActorRefProvider.actorOf` 会在校验完 `LocalScope` 冲突、集群开启状态、以及本地 `Dispatcher`/`Mailbox` 配置合法性之后，返回一个携带 `props` 与 `deploy` 的 `RemoteActorRef`。它的路径会被拼装成独特的反向定位格式：

```text
tapio://<system>@<remote-host>:<remote-port>/remote/<local-proto>/<local-hostPort>/<original-elements>#<uid>
```

当 `ref.start()` 被调用时，`useActorOnNode` 会向远端 `rootGuardian` 下的 `/remote` 发送一条 `DaemonMsgCreate`。对端的 [RemoteDaemon.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteDaemon.java) 继承自 `VirtualPathContainer`，负责：

1. 检查 `terminating.get()`（停机中直接丢弃）与 `untrustedMode`（开启 `tapio.remote.classic.untrusted-mode = on` 时丢弃 `DaemonMsgCreate`）。
2. 把远端发来的 `Deploy` scope 强行替换为 `LocalScope.INSTANCE`，避免在目标节点引发二次远程部署死循环。
3. 在本地调用 `provider.actorOf(...)` 创建真正的本地子 Actor，记录进 `parent2children` 并 `watch` 它，同时订阅 `AddressTerminatedTopic`——一旦发起部署的父节点失联，所有由该父节点挂载在 `/remote` 下的子 Actor 都会被自动停止。

> [!WARNING]
> 开启 `untrusted-mode = on` 时，不仅 [RemoteDaemon.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteDaemon.java) 会拒绝远程创建 Actor，入站派发器 [DefaultMessageDispatcher.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/DefaultMessageDispatcher.java) 也会拦截所有发往 `remoteDaemon` 的消息、所有 `PossiblyHarmful` 消息（例如 `PoisonPill`、`Kill`），并要求 `ActorSelectionMessage` 必须指向 `rootGuardian()` 且路径命中 `tapio.remote.classic.trusted-selection-paths` 白名单，否则直接丢弃。

---

## 二、传输层三段分层：从 Netty 字节流到协议句柄

Tapio 没有让业务 Actor 直接操作 Netty `Channel`，而是严格遵循 Classic Remoting 的分层契约：`NettyTransport` → `ActorTransportAdapter` → `TapioProtocolTransport`。

```mermaid
flowchart LR
    EM["EndpointManager (/system/endpointManager)"]
    TPT["TapioProtocolTransport (scheme: tapio)"]
    TPM["TapioProtocolManager (/system/transports/...)"]
    PSA["ProtocolStateActor (AbstractFSM)"]
    NT["NettyTransport (scheme: tcp, Netty 4.2)"]
    CH["NioSocketChannel (AUTO_READ gated)"]

    EM -- "listen / associate" --> TPT
    TPT -- "RegisterTransportActor / AssociateUnderlying" --> TPM
    TPM -- "create child" --> PSA
    PSA -- "associate / write / disassociate" --> NT
    NT -- "LengthFieldBasedFrameDecoder(4B)" --> CH
    CH -. "InboundPayload / Disassociated" .-> PSA
    PSA -. "TapioProtocolHandle" .-> EM
```

### 2.1 `Transport` SPI 与异步“延迟注册读监听器”契约

查看 [Transport.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/Transport.java)，它的设计非常克制，只有 `listen()`、`associate(Address)`、`shutdown()`、`managementCommand(Object)` 四个核心异步入口，却藏着一个极关键的防丢帧设计：**`listenerPromise` 与 `readHandlerPromise` 的双阶段握手**。

- `listen()` 返回 `ListenResult(listenAddress, listenerPromise)`：底层端口绑定成功后**暂不开始读连接**，必须等上层完成 `listenerPromise` 注册 `AssociationEventListener` 后才会放行 accept。
- `associate()` 返回的 `AssociationHandle` 自带 `readHandlerPromise`：TCP 三次握手建立后**同样暂不读取业务数据**，必须等上层（即 `ProtocolStateActor` 或 `EndpointWriter`）完成 `readHandlerPromise` 后才开启读取。

### 2.2 `NettyTransport`：Netty 4.2 与 `AUTO_READ` 背压门控

[NettyTransport.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/netty/NettyTransport.java) 直接基于 Netty 4.2 的 `MultiThreadIoEventLoopGroup(..., NioIoHandler.newFactory())` 实现：

- **帧边界**：Pipeline 只装两个极简编解码器——`LengthFieldBasedFrameDecoder(settings.MaxFrameSize, 0, 4, 0, 4, true)` 与 `LengthFieldPrepender(4)`，即 4 字节大端长度头 + 变长载荷体。`maximum-frame-size` 默认 `128000b`（配置校验硬下限 `32000` 字节）。
- **两级 `AUTO_READ = false` 门控**：
  - `ServerBootstrap` 的 `option(ChannelOption.AUTO_READ, false)` 在 `listenerPromise` 完成后才切到 `true`；
  - `childOption(ChannelOption.AUTO_READ, false)` 和客户端 `Bootstrap` 的 `option(ChannelOption.AUTO_READ, false)` 都在 `readHandlerPromise` 完成后才切到 `true`。
  - 为了彻底消除竞态，内部 `NettyAssociationHandle` 还维护了一个 `ConcurrentLinkedQueue<HandleEvent> bufferedEvents`：如果极少数事件在 `registeredListener` 赋值前的窗口到达，会先入队，待监听器就绪时 `drainBuffered` 按序排空。
- **写可写性背压**：`write(ByteString)` 在 `!channel.isActive() || !channel.isWritable()` 时直接返回 `false`（不抛异常、不无限堆积 Netty 出站缓冲区），把这个信号一路向上传给 `EndpointWriter` 触发自适应退避缓冲。
- **优雅关闭顺序**：`gracefulClose` 先 `writeAndFlush(Unpooled.EMPTY_BUFFER)` 再挂 `ChannelFutureListener.CLOSE`；`shutdown()` 先关 `serverChannel`，再依次对 `allChannels` 执行 `writeAndFlush → disconnect → close`，最后关闭两个 EventLoopGroup。

### 2.3 `ActorTransportAdapter` 与 `TapioProtocolTransport`

[ActorTransportAdapter.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/ActorTransportAdapter.java) 继承自 `AbstractTransportAdapter`，它的职责是把回调式的 `Transport` 包装成 Actor 托管的传输层：

- 启动监听时，它通过 `Patterns.ask` 向 `/system/transports`（由 `Remoting.TransportSupervisor` 监管）发送 `RegisterTransportActor`，注册一个管理 Actor（对于 Tapio 协议就是 [TapioProtocolManager.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/TapioProtocolManager.java)）。
- 收到 `ListenUnderlying` / `AssociateUnderlying` 后，所有状态变化都被序列化到 `TapioProtocolManager` 的邮箱中。
- [TapioProtocolTransport.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/TapioProtocolTransport.java) 在此基础上叠加了一层协议 scheme（默认 `"tapio"`，叠加 `tcp` 形成 `tapio.tcp`），并新增了带 `Optional<Long> refuseUid` 约束的 `associate(Address, Optional<Long>)` 重载——这个 `refuseUid` 是防止连上已被隔离旧节点 UID 的第一道防线。

`TapioProtocolManager` 本身使用 `OneForOneStrategy(Stop)`：每来一条入站连接或出站 `associate` 请求，它就从 `AddressUidExtension` 读取本机 `longAddressUid`，按配置实例化一个传输层 `FailureDetector`（默认 `DeadlineFailureDetector`，心跳间隔 `4s`、可接受暂停 `120s`），然后创建一个专属的 `ProtocolStateActor` 子 Actor 全权托管这条连接的生命周期。

---

## 三、ProtocolStateActor：三态 FSM 管住握手、心跳与断连

打开 [ProtocolStateActor.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/ProtocolStateActor.java)，它是一个非常教科书级的 `AbstractFSM<AssociationState, ProtocolStateData>` 实现。它把一条 TCP 连接的整个生命抽象成三个状态：

- `Closed`：仅出站连接有此初始态，正在等待底层 `transport.associate(...)` 返回句柄。
- `WaitHandshake`：底层 TCP 已通，正在等待对端的 `ASSOCIATE` PDU 回应（入站连接的初始态就是这里）。
- `Open`：握手完成，进入业务载荷透传与软状态心跳检测阶段。

```mermaid
stateDiagram-v2
    [*] --> Closed: 出站 initiate (pipe Handle)
    [*] --> WaitHandshake: 入站接入 (完成 readHandlerPromise)

    Closed --> Closed: sendAssociate 失败 (5ms 重试)
    Closed --> WaitHandshake: sendAssociate 成功 (启动心跳)
    Closed --> [*]: Status.Failure / HandshakeTimer / Disassociate

    WaitHandshake --> WaitHandshake: 入站回 Associate 失败 (InboundAssociateRetry)
    WaitHandshake --> Open: 出站收到合法 Associate (取消握手定时器)
    WaitHandshake --> Open: 入站收到 Associate 且应答发送成功
    WaitHandshake --> [*]: refuseUid 命中 (回 Quarantined)
    WaitHandshake --> [*]: HandshakeTimer 超时 / Disassociate

    Open --> Open: Heartbeat / Payload (更新 FD)
    Open --> Open: HandleListenerRegistered (排空 queue)
    Open --> [*]: FD 不可用 / Disassociate / DisassociateUnderlying
```

让我们顺着源码看清四个极易被忽略、但对稳定性至关重要的设计细节：

1. **握手定时器配置的一个 subtle 细节**：
   看 [TapioProtocolSettings.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/TapioProtocolSettings.java)：当 `enabled-transports` 包含 `tapio.remote.classic.netty.tcp` 时，`HandshakeTimeout` 实际读取的是 `tapio.remote.classic.netty.tcp.connection-timeout`（默认 `15s`），而非 `tapio.remote.classic.handshake-timeout`（默认同为 `15s`）。调参时如果不看源码，很容易改错键。

2. **拒绝隔离 UID 发生在握手阶段**：
   在 `WaitHandshake` 处理出站应答 `TapioPduCodec.Associate` 时，如果 `refuseUid.isPresent() && refuseUid.get() == info.uid()`，状态机会**立刻向对端发回 `DISASSOCIATE_QUARANTINED` 指令**，并以 `FSM.Failure(ForbiddenUidReason.INSTANCE)` 停止。在 `handleTermination` 里，这会被翻译成 `Transport.InvalidAssociationException("The remote system has a UID that has been quarantined. Association aborted.")`，从而阻止任何业务消息流向一个已隔离的旧进程。

3. **背压下的 `ASSOCIATE` 重试与 `AssociatedWaitHandler` 缓存**：
   - 出站发 `ASSOCIATE` 若因 Netty 写缓冲区满返回 `false`，会留在 `Closed` 态并按 `backoff-interval`（默认 `5ms`）定时重试。
   - 入站回 `ASSOCIATE` 若返回 `false`，则切入 `InboundAssociateRetry` 数据态并按 `5ms` 调度 `RetryInboundAssociate`（修复了早期的连接卡死问题）。
   - 握手刚成功、但上层 `EndpointWriter`/`EndpointReader` 还没完成 `readHandlerPromise` 注册时，状态机已经进入 `Open`，但数据载体是 `AssociatedWaitHandler(..., queue)`：此期间到达的业务载荷会暂存入 `ArrayDeque<ByteString>`，直到收到 `HandleListenerRegistered` 才按 FIFO 顺序排空并切到 `ListenerReady`。

4. **全链路失败清理防句柄泄漏**：
   即使出站 `ProtocolStateActor` 在 `Closed` 态还没拿到 `Handle` 就提前终止（比如超时），`handleTermination` 仍会检查 `outboundAssociateFuture`，一旦底层 TCP 随后连上，就立刻调用 `handle.disassociate(...)` 关闭句柄，绝不泄漏文件描述符。

此外，在 `Open` 态下，**每一条到达的 `Heartbeat` 或业务 `Payload` 都会触发 `failureDetector.heartbeat()`**。也就是说业务流量本身就在“喂活”传输层失效检测器；只有在心跳定时器触发时 `failureDetector.isAvailable()` 返回 `false`，状态机才会发 `Disassociate(Unknown)` 并终止。

---

## 四、TapioPduCodec 线协议帧格式与五大序列化器

Tapio 并没有引入 `protoc` 编译 `.proto` 文件，而是直接使用 `protobuf-java` 的 `CodedInputStream` / `CodedOutputStream` 手写线协议编解码。这种“零构建期代码生成依赖”的方案让 Maven 构建极其轻量，同时保持了清晰的 Protobuf wire format 结构。

### 4.1 两层 Protobuf 信封：PDU 外壳与 `AckAndEnvelopeContainer`

查看 [TapioPduCodec.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/TapioPduCodec.java)，每一帧 TCP 数据在剥离 4 字节长度头后，结构如下：

```mermaid
flowchart TD
    FRAME["TCP 帧: 4 字节大端长度头 + PDU 字节体"]
    PDU["TapioPdu (field 1 payload 或 field 2 control)"]
    CTRL["Control: field 1 CommandType (ASSOCIATE / DISASSOCIATE* / HEARTBEAT) + field 2 HandshakeInfo"]
    HS["HandshakeInfo: field 1 AddressData + field 2 fixed64 uid"]
    CONT["AckAndEnvelopeContainer: field 1 AcknowledgementInfo + field 2 RemoteEnvelope"]
    ACK["AcknowledgementInfo: cumulativeAck + nacks[]"]
    ENV["RemoteEnvelope: recipientPath + SerializedMessage + senderPath? + seq?"]

    FRAME --> PDU
    PDU -- "field 2 (控制帧)" --> CTRL
    CTRL --> HS
    PDU -- "field 1 (载荷帧)" --> CONT
    CONT --> ACK
    CONT --> ENV
```

摘录 `TapioPduCodec.constructMessage` 的核心骨架，可以看到它如何把可选的 ACK、接收方路径、序列化后的业务载荷、发送方路径和可选系统消息序号打进一个容器：

```java
// 摘自 TapioPduCodec.java
if (ackOption.isPresent()) {
    Ack ack = ackOption.get();
    List<Long> nacks = ack.nacks().stream().map(SeqNo::rawValue).toList();
    WireFormats.AcknowledgementInfo ackInfo =
            new WireFormats.AcknowledgementInfo(ack.cumulativeAck().rawValue(), nacks);
    // ... 写入 field 1
    out.writeByteArray(1, ackBaos.toByteArray());
}
String recipientPath = recipient.path().toSerializationFormat();
String senderPath = null;
if (senderOption.isPresent() && senderOption.get() != ActorRef.noSender) {
    ActorRef senderRef = senderOption.get();
    senderPath = senderRef.path().address().host() == null
            ? senderRef.path().toSerializationFormatWithAddress(localAddress)
            : Serialization.serializedActorPath(senderRef);
}
WireFormats.RemoteEnvelope env = new WireFormats.RemoteEnvelope(
        recipientPath, serializedMessage, senderPath, seqOpt.map(SeqNo::rawValue).orElse(null));
// ... 写入 field 2
out.writeByteArray(2, envBaos.toByteArray());
```

注意 `senderPath` 的细节：**如果发送方是本地 Actor（`address().host() == null`），这里会自动补上本次通信选定的 `localAddress`**，这样对端收到的 `getSender()` 就是可回信的完整远端路径，而不是无法路由的本地路径。

解码端 `decodeMessage` 则使用 `RemoteActorRefProvider.resolveActorRefWithLocalAddress(path, localAddress)` 把路径还原为本地真实 `InternalActorRef` 或远端 `RemoteActorRef`。之后 [DefaultMessageDispatcher.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/DefaultMessageDispatcher.java) 会按 `remoteDaemon` / 本地 `ActorSelectionMessage` / `PossiblyHarmful` / `SystemMessage` / 普通消息逐一分派。

### 4.2 五大内置序列化器（对照 `reference.conf`）

在 [reference.conf](../../../tapio-remote/src/main/resources/reference.conf) 中，`tapio-remote` 注册了 5 个内置序列化器，每个都有固定的 `serialization-identifiers` ID：

| 名称 | 序列化器类 | ID | `includeManifest` | 负责对象与设计亮点 |
| --- | --- | --- | --- | --- |
| `proto` | [ProtobufSerializer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/serialization/ProtobufSerializer.java) | `2` | `true` | 绑定 `GeneratedMessage`，缓存 `parseFrom(byte[])` 反射 `Method`；反序列化前通过 `checkAllowedClass` 强制校验 `MessageLite` 与 `tapio.remote.serialization.protobuf.allowed-classes` 白名单 |
| `daemon-create` | [DaemonMsgCreateSerializer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/serialization/DaemonMsgCreateSerializer.java) | `3` | `false` | 序列化 `DaemonMsgCreate`（含 `Props` 的 `actorClass` 与参数、`Deploy` 的 `Scope`/`dispatcher`/`mailbox`、目标 `path`、`supervisor` 路径） |
| `tapio-containers` | [MessageContainerSerializer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/serialization/MessageContainerSerializer.java) | `6` | `false` | 序列化 `ActorSelectionMessage`（内嵌 `SerializedMessage` + `SelectParent`/`SelectChildName`/`SelectChildPattern` 元素链 + `wildcardFanOut` 标志） |
| `tapio-misc` | [MiscMessageSerializer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/serialization/MiscMessageSerializer.java) | `16` | 字符串 Manifest | 继承 `SerializerWithStringManifest`，用短字符串 manifest（`"A"`=`Identify`, `"B"`=`ActorIdentity`, `"G"`=`ActorRef`, `"P"`=`PoisonPill`, `"K"`=`Kill`, `"RWHB"`/`"RWHR"`=`RemoteWatcher` 心跳, `"AIEX"`=`ActorInitializationException` 等）零反射编解码 17 类高频内置对象 |
| `tapio-system-msg` | [SystemMessageSerializer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/serialization/SystemMessageSerializer.java) | `22` | `false` | 序列化 `Create` / `Recreate` / `Suspend` / `Resume` / `Terminate` / `Supervise` / `Watch` / `Unwatch` / `Failed` / `DeathWatchNotification` 共 10 种系统消息，递归借助 `MessageSerializer` 编码内嵌异常载荷 |

> [!TIP]
> 在 [ProtobufSerializer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/serialization/ProtobufSerializer.java) 中，`allowed-classes` 在默认配置下为空列表 `[]`（表示不额外收窄，只校验 `MessageLite`）。生产环境暴露公网或跨信任域通信时，建议显式列出允许反序列化的 Protobuf 消息基类或具体类，防止任意 `MessageLite` 解析触发放大攻击。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [RemoteActorRefProvider.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteActorRefProvider.java) | `remote/.../remote/RemoteActorRefProvider.scala` | 保留组合 `LocalActorRefProvider` 与 `MinimalTerminator` 语义；配置根与 scheme 统一使用 `tapio` |
| [Remoting.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/Remoting.java) | `remote/.../remote/Remoting.scala` | 以 `CompletableFuture` 与 `Patterns.ask` 替代 Scala `Future`/`Promise`；保留 `/system/transports` `TransportSupervisor` |
| [RemoteActorRef.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteActorRef.java) | `remote/.../remote/RemoteActorRefProvider.scala`（`RemoteActorRef`） | 拆分顶层 Java 文件；保留 `isWatchIntercepted` 拦截至 `RemoteWatcher` |
| [RemoteDaemon.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteDaemon.java) | `remote/.../remote/RemoteDaemon.scala` | 保留 `UntrustedMode` 与 `AddressTerminatedTopic` 自动清理子 Actor |
| [Transport.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/Transport.java) | `remote/.../remote/transport/Transport.scala` | `ListenResult` 使用 Java `record`；`AssociationEvent` 密封/标记接口 |
| [NettyTransport.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/netty/NettyTransport.java) | `remote/.../remote/transport/netty/NettyTransport.scala` | 升级至 Netty `4.2.21.Final`（`MultiThreadIoEventLoopGroup` + `NioIoHandler`）；**未移植 SSL/TLS transport**（`enable-ssl` 不生效）与 `UDP` transport |
| [ActorTransportAdapter.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/ActorTransportAdapter.java) | `remote/.../remote/transport/ActorTransportAdapter.scala` | `TransportOperation` 使用 Java `sealed interface` + `record` |
| [TapioProtocolTransport.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/TapioProtocolTransport.java) | `remote/.../remote/transport/AkkaProtocolTransport.scala` | 品牌前缀 `Akka`/`Pekko` 统一为 `Tapio`；`manager-name-prefix` 为 `tapioprotocolmanager` |
| [TapioProtocolManager.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/TapioProtocolManager.java) | `remote/.../remote/transport/AkkaProtocolTransport.scala`（`ProtocolManager`） | 独立文件托管入站/出站 `ProtocolStateActor`；沿用 `OneForOneStrategy(Stop)` |
| [ProtocolStateActor.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/ProtocolStateActor.java) | `remote/.../remote/transport/AkkaProtocolTransport.scala`（`ProtocolStateActor`） | `ProtocolStateData` 使用 `sealed interface`；包含 `#4425` 句柄泄漏防护与入站 `Associate` 重试 |
| [TapioPduCodec.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/TapioPduCodec.java) | `remote/.../remote/transport/AkkaPduCodec.scala` | **手写 `CodedInputStream`/`CodedOutputStream`（`protobuf-java` `4.36.2`），零 `protoc` 构建期依赖**；仅用于 Tapio 节点互通，未做与原版 Pekko 节点的二进制字节级互操作校验 |
| [DefaultMessageDispatcher.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/DefaultMessageDispatcher.java) | `remote/.../remote/Endpoint.scala`（`DefaultMessageDispatcher`） | 对齐 `UntrustedMode`、`TrustedSelectionPaths`、`PossiblyHarmful` 过滤 |
| [ProtobufSerializer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/serialization/ProtobufSerializer.java) 等 5 个序列化器 | `remote/.../remote/serialization/*.scala` | 全部手写 `CodedInputStream`/`CodedOutputStream`，无 `.proto` 编译产物；`MiscMessageSerializer` 以 `switch` 表达式匹配字符串 manifest |

> [!NOTE]
> **范围边界说明**：Tapio 仅移植 Classic Remoting（Netty 4.2 TCP），**未移植 Artery（依赖 `pekko-stream` 与 Aeron）**、**未移植 SSL/TLS**、**未移植 JFR FlightRecorder**。此外，手写 Protobuf 编解码器面向 Tapio 内部集群互通，若未来需要与原生 Pekko 节点混布，需补做 wire-format 字节级回归验证。

---

## 读完源码的实战直觉与避坑指南

1. **大消息直接被丢弃，而非静默分片**：`NettyTransport` 与 `EndpointWriter`（下一篇详述）都不会帮你把超大对象拆包。超过 `maximum-frame-size`（默认 `128000b`）的载荷会被整帧丢弃。生产中大文件、大快照应走流式分块、对象存储或外部协议，调大帧上限时也要警惕内存峰值与队头阻塞。
2. **调整握手超时时注意键名陷阱**：在 [TapioProtocolSettings.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/transport/TapioProtocolSettings.java) 中，只要启用了 `tapio.remote.classic.netty.tcp`，真正生效的握手超时是 `tapio.remote.classic.netty.tcp.connection-timeout`，而不是外层的 `tapio.remote.classic.handshake-timeout`。
3. **区分“传输层心跳”和“Watch 心跳”**：`transport-failure-detector`（默认 `DeadlineFailureDetector`，`4s` 间隔、`120s` 暂停）只负责检测单条 TCP 链路是否彻底死掉；真正的分布式节点健康判定由 `watch-failure-detector`（默认 `PhiAccrualFailureDetector`，`1s` 间隔、`10s` 暂停）或集群心跳负责。把 `transport-failure-detector` 调得过敏感会导致短暂 GC 就断连重建握手。
4. **不要在生产裸开远程部署**：除非处于完全受控内网，否则应保持 `untrusted-mode` 与安全策略审慎评估；且不要忘记 `use-unsafe-remote-features-outside-cluster` 默认是 `off`，跨节点 Watch 和远程部署在非集群场景下是被显式劝阻的。

---

传输层和协议状态机解决了“单条 TCP 连接怎么建立、怎么握手、怎么编解码”的问题。但现实分布式世界里，两条节点之间可能同时并发建链、写缓冲区会爆满、连接会闪断重连、旧进程可能带着过期 UID 诈尸、系统消息（`Watch`/`Terminate`/`Supervise`）更不能因为闪断而丢失或乱序——下一篇，我们将沿着 `TapioProtocolHandle` 往上走，解剖 `EndpointManager`、`ReliableDeliverySupervisor`、`EndpointWriter`/`EndpointReader` 与 `PhiAccrualFailureDetector`。

[返回总目录](README.md) | [上一篇：07 · 走向分布式的三块基石](07-serialization-coordination-and-discovery.md) | [下一篇：09 · Classic Remoting（下）](09-remoting-endpoint-and-failure-detection.md)
