[返回总目录](README.md) | [上一篇：08 · Classic Remoting（上）](08-remoting-transport-and-protocol.md) | [下一篇：10 · Cluster 核心（上）](10-cluster-gossip-and-membership.md)

# 09 · Classic Remoting（下）：Endpoint 可靠投递、隔离机制与 Phi 故障检测

上一篇我们拿到了完成握手的 `TapioProtocolHandle`——它本质上是一条“能收发 PDU 帧、知道对端 UID、自带链路心跳”的双向通道。但这距离“可靠的分布式 Actor 通信”还差很远：当 A 节点和 B 节点几乎同时向对方发起连接时该留哪条？TCP 闪断期间发出的 `Watch` 和 `Terminate` 系统消息怎么做到不丢、不重、有序？如何区分“短暂网络抖动（Gated）”和“必须重启进程的致命分裂（Quarantined）”？故障检测器又是怎么靠数学模型算出一个节点“疑似挂掉”的概率的？

## 带着问题读源码

1. **普通消息和系统消息走的是同一条 TCP 连接，Tapio 如何做到“普通消息 at-most-once，而系统消息（`Watch`/`Supervise`/`Terminate`）有序可靠重传”？**
2. **当远端节点重启导致 UID 变化，或者旧连接还没死新连接就已经打进来时，`EndpointManager` 如何靠 `EndpointRegistry` 与 `TakeOver` 交接协议守住消息顺序与防脑裂边界？**
3. **固定超时的心跳检测在 GC 抖动和云网络波动下误报极高，`PhiAccrualFailureDetector` 是如何把“二元生死”变成连续可疑值 $\phi$ 的？**

---

## 一、EndpointManager 与 EndpointRegistry：三条策略线守住节点边界

[EndpointManager.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/EndpointManager.java) 运行在 `/system/endpointManager`，它是 Classic Remoting 整个端点层的唯一中枢。因为所有命令（`Send`、`InboundAssociation`、`Quarantine`、`GotUid`、`Terminated`、`Prune`、`ShutdownAndFlush`）都串行进入它的邮箱，它内部的 `EndpointRegistry` **不需要任何锁或并发集合**——纯粹用 `HashMap` 就能维护严密的状态机。

### 1.1 `EndpointPolicy` 三态：`Pass` / `Gated` / `Quarantined`

对于任意远端规范地址 `canonicalAddress(addr)`，`EndpointRegistry.addressToWritable` 只允许三种策略：

- **`Pass(ActorRef endpoint, Optional<Long> uid)`**：存在活跃的出站可写端点（其真实 Actor 是 `ReliableDeliverySupervisor`）。注意出站刚发起时 `uid` 为 `Optional.empty()`，直到握手成功收到 `GotUid` 才补写。
- **`Gated(long deadlineNanos)`**：临时门控墓碑。当连接失败、对端优雅停机、或握手超时时，地址会被门控 `retry-gate-closed-for`（默认 `5s`）。门控期间所有发往该地址的普通消息直接路由进 `deadLetters`，避免雪崩式重连风暴；到期后下次 `Send` 自动重建端点。
- **`Quarantined(long uid, long deadlineNanos)`**：硬隔离墓碑。当系统消息重传彻底超时、重传缓冲区溢出、收到对端 `DISASSOCIATE_QUARANTINED`、或上层 Cluster/RemoteWatcher 显式下发 `Quarantine(addr, uid)` 时触发，默认保留 `quarantine-after-silence`（`2d`）。

除了主策略表，`EndpointRegistry` 还额外维护了三张 UID 精确防御表：

1. `addressToRefuseUid`：明确被隔离的远端 UID，任何带该 UID 的入站连接都会被回发 `Quarantined` 并立刻踢掉。
2. `addressToStaleUid`：已被更新 incarnation UID 取代的旧 UID（不覆盖显式隔离表），阻止滞留的旧连接借尸还魂。
3. `probeRestoreQuarantinedUid`：当本地尝试向一个被隔离节点探测新连接、尚未确认新 UID 前，若探测失败（比如对端还没重启），`keepQuarantinedOr` 会把策略恢复回 `Quarantined`，防止隔离状态被一次失败的探测意外降级成 `Gated`。

```mermaid
flowchart TD
    S["Send(remoteAddr)"] --> P{"EndpointRegistry 策略"}
    P -- "缺失" --> C["创建 ReliableDeliverySupervisor (Pass, uid=empty)"]
    P -- "Pass" --> W["投递给现有 supervisor"]
    P -- "Gated (未过期)" --> DL["直接转投 deadLetters"]
    P -- "Gated (已过期)" --> C
    P -- "Quarantined" --> C2["创建新 supervisor (携带 refuseUid 探测新 UID)"]

    C -- "GotUid(uid)" --> Q{"uid 是隔离或 stale?"}
    C2 -- "GotUid(uid)" --> Q
    Q -- "是 (quarantined)" --> R1["保持 Quarantined + 停止端点"]
    Q -- "是 (stale)" --> R2["Gated 5s + 停止端点"]
    Q -- "否 (新 incarnation)" --> R3["登记旧 UID 为 stale + 接受新 UID"]
```

### 1.2 被动连接复用与 `TakeOver` 接管屏障

当 B 节点连入 A 节点时，如果 `use-passive-connections = on`（默认开启）且 A 当前没有到 B 的可写端点，A 会**直接复用这条入站 TCP 连接作为双向可写端点**（`writing = true`），省下一条 TCP 连接和一次握手。

但如果双方并发建链或重连，就会出现“已经有一个活跃读端，又来了同 UID 的新入站连接”。`EndpointManager` 在这里设计了极其精密的交接流程：

- 若已有 `readOnlyEndpoint` 且 UID 相同：将旧句柄标记 `inboundMessageDispatched` 传给新句柄，向旧 `EndpointWriter` 发送 `TakeOver(newHandle, self)`，并把新句柄登记进 `pendingReadHandoffs`。
- 若已有可写端点 `Pass(ep, uidOpt)` 且 `uidOpt` 尚未确认：暂存入站连接到 `stashedInbound`，并向 `ep` 询问 `IsIdle`。
- 若已有可写端点且 UID 相同：向 `ep` 发 `StopReading(ep, self)`，同时补发 `Ungate` 唤醒重连逻辑，等它确认旧读端停止后再让新 `readOnlyEndpoint` 接班。
- **关键的顺序保底**：如果临时接管的 `readOnlyEndpoint` 已经向本地派发过消息（`wasDispatched == true`），之后却中途断开，[EndpointManager.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/EndpointManager.java) 的 `resumeReadingIfNeeded` **绝不会恢复旧的出站读端**（因为那可能破坏消息顺序），而是果断向可写端点发出 `ReliableDeliverySupervisor.Reconnect` 重建链路！

---

## 二、ReliableDeliverySupervisor 与 AckedBuffer：系统消息的可靠引擎

普通消息走 `EndpointWriter` 发出去就不再保留副本，是标准的 **at-most-once**。而 `SystemMessage`（`Create`、`Recreate`、`Watch`、`Unwatch`、`Supervise`、`Terminate`、`Failed`、`DeathWatchNotification`）关系到整个 Actor 监督树与 DeathWatch 的一致性，必须做到**跨闪断有序、不丢、不重**。

这一重任落在 [ReliableDeliverySupervisor.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/ReliableDeliverySupervisor.java) 和三个不可变核心数据结构上。

### 2.1 `SeqNo`：模 $2^{64}$ 的回绕比较

系统消息序号可能长期运行后跨越 `Long.MAX_VALUE`。打开 [SeqNo.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/SeqNo.java)：

```java
// 摘自 SeqNo.java
public static final Comparator<SeqNo> ORD = (x, y) -> {
    int sgn = Long.compare(x.rawValue, y.rawValue);
    if (((x.rawValue - y.rawValue) * sgn) < 0L) {
        return -sgn;
    }
    return sgn;
};

public boolean isSuccessor(SeqNo that) {
    return (this.rawValue - that.rawValue) == 1L;
}
```

利用二补码减法自然回绕的特性，即使 `rawValue` 从 `Long.MAX_VALUE` 加 1 变成 `Long.MIN_VALUE`，`isSuccessor` 依然返回 `true`，`ORD` 依然能正确比较前后顺序。

### 2.2 双端不可变缓冲区：`AckedSendBuffer` 与 `AckedReceiveBuffer`

- **发送端 [AckedSendBuffer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/AckedSendBuffer.java)**：
  - 保存 `nonAcked`（尚未被累积确认）、`nacked`（被显式报告空洞等待重传）和 `maxSeq`。
  - `buffer(msg)` 强制校验单调递增；若 `nonAcked.size() == capacity`（默认 `system-message-buffer-size = 20000`），抛出 `ResendBufferCapacityReachedException`，最终升级为 `HopelessAssociation` 触发隔离。
  - `acknowledge(ack)` 若收到 `cumulativeAck > maxSeq`（通常是重连前后的过期 ACK），直接忽略；否则收集命中的 NACK 消息，如果 `newNacked.size() < ack.nacks().size()` 说明应重传的消息已丢失，抛出 `ResendUnfulfillableException` 同样触发隔离！

- **接收端 [AckedReceiveBuffer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/AckedReceiveBuffer.java)**：
  - 用 `TreeSet` 按 `SeqNo` 升序缓存乱序到达的消息，维护 `lastDelivered` 与 `cumulativeAck`。
  - `extractDeliverable()` 从 `lastDelivered` 开始提取所有连续后继，遇到空洞就把空洞区间里的每个序号填进 `nacks` 集合，返回 `ExtractResult(updated, deliverable, Ack(cumulativeAck, nacks))`。
  - `mergeFrom(that)` 专门服务于**同一 UID 重连后的跨 EndpointReader 状态衔接**：取更大的 `lastDelivered` 和 `cumulativeAck`，并过滤掉所有 `<= mergedLastDelivered` 的已投递旧消息。

```java
// 摘自 AckedReceiveBuffer.java
for (T bufferedMsg : buf) {
    if (bufferedMsg.seq().isSuccessor(updatedLastDelivered)) {
        deliver.add(bufferedMsg);
        updatedLastDelivered = updatedLastDelivered.inc();
    } else if (!bufferedMsg.seq().isSuccessor(prev)) {
        long diff = bufferedMsg.seq().rawValue() - prev.rawValue() - 1L;
        while (diff > 0L) {
            nacks.add(new SeqNo(prev.rawValue() + diff));
            diff -= 1L;
        }
    }
    prev = bufferedMsg.seq();
}
```

这套“累积确认 + 精确空洞 NACK”的双端协议非常轻量：只要中间没有丢包，回传的 `Ack` 里 `nacks` 永远是空集，几乎没有额外字节开销；一旦某条系统消息在闪断期间丢失，接收端立刻通过空洞区间精准点名重传，不必回退整个窗口。

### 2.3 四种行为态：`active` / `gated` / `idle` / `flushWait`

```mermaid
stateDiagram-v2
    [*] --> active: 启动并创建 EndpointWriter

    active --> active: GotUid (UID 变化则 reset 缓冲区) / AckFromReader / 重传
    active --> gated: EndpointWriter 失败 (非 AssociationProblem)
    active --> gated: Reconnect 指令 (earlyUngateRequested=true)
    active --> idle: EndpointWriter 正常 Terminated (启动静默定时器)
    active --> flushWait: FlushAndStop

    gated --> gated: SystemMessage 入 buffer / 普通消息进 deadLetters
    gated --> active: Ungate 且有未确认消息 (未超 bailoutAt)
    gated --> idle: Ungate 且无未确认消息
    gated --> [*]: bailoutAt 超时 (抛 HopelessAssociation 触发隔离)

    idle --> active: 收到新 Send / AttemptSysMsgRedelivery 发现未确认 / ResumeReading
    idle --> [*]: TooLongIdle (超 2d 抛 HopelessAssociation)

    flushWait --> [*]: EndpointWriter Terminated
```

几个非常关键的工程参数（来自 [reference.conf](../../../tapio-remote/src/main/resources/reference.conf)）：

- `resend-interval = 2 s`：未收到 ACK 时每隔 2 秒重发一批。
- `resend-limit = 200`：每次批量重传及放行上限，避免重连瞬间把网络打满。
- `initial-system-message-delivery-timeout = 3 m`：进入 `gated` 且缓冲区非空时开始倒计时 `bailoutAtNanos`，3 分钟内还送不出去直接抛 `HopelessAssociation` 隔离对端——宁可杀掉失联关系，也不让监督树永远卡死。
- `quarantine-after-silence = 2 d`：`idle` 态下静默超过 2 天自动升级隔离并清理重传状态。
- `postStop()`：结束时把剩余所有 `nacked` 与 `nonAcked` 系统消息剥掉序号（`withoutSeq()`）投递进 `deadLetters`，并从 `receiveBuffers` 移除本 `Link`。

---

## 三、EndpointWriter 与 EndpointReader：写背压、捎带 ACK 与 Handoff 屏障

[EndpointWriter.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/EndpointWriter.java) 和 [EndpointReader.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/EndpointReader.java) 是真正面向 `TapioProtocolHandle` 做读写的一对搭档。

### 3.1 `EndpointWriter` 的四态与自适应退避

- `initializing`：出站握手尚未完成，所有 `Send` 先入缓冲区（`PriorityMessage` 进 `prioBuffer`，其余进 `buffer`）。收到 `Handle` 后上报 `GotUid` 给 `ReliableDeliverySupervisor`，启动 `EndpointReader`，然后转入 `writing` 或 `buffering`。
- `writing`：正常直写。一旦 `h.write(pdu)` 返回 `false`（底层 Netty `channel.isWritable()` 为假），立即把消息压入缓冲区并切入 `buffering`。
- `buffering`：先清空 `prioBuffer`，再按 `SEND_BUFFER_BATCH_SIZE = 5` 一小批一小批写 `buffer`。如果单轮写出量很少，启用 `fullBackoff = true` 交给调度器等 `backoff-interval`（`5ms`）；否则走**自适应退避**：在 `backoff-remote-dispatcher` 线程上用 `LockSupport.parkNanos(remaining)` 做亚毫秒级精细睡眠（范围 `300 µs` ~ `2 ms`），写出占比 `>= 60%` 收缩延迟，`<= 20%` 放大延迟。缓冲量超过 `log-buffer-size-exceeding`（默认 `50000`）时，每 5 秒打一条流控告警日志。

```java
// 摘自 EndpointWriter.java
private void adjustAdaptiveBackoff() {
    maxWriteCount = Math.max(writeCount, maxWriteCount);
    if (writeCount <= SEND_BUFFER_BATCH_SIZE) {
        fullBackoff = true;
        adaptiveBackoffNanos = Math.min((long) (adaptiveBackoffNanos * 1.2), MAX_ADAPTIVE_BACKOFF_NANOS);
    } else if (writeCount >= maxWriteCount * 0.6) {
        adaptiveBackoffNanos = Math.max((long) (adaptiveBackoffNanos * 0.9), MIN_ADAPTIVE_BACKOFF_NANOS);
    } else if (writeCount <= maxWriteCount * 0.2) {
        adaptiveBackoffNanos = Math.min((long) (adaptiveBackoffNanos * 1.1), MAX_ADAPTIVE_BACKOFF_NANOS);
    }
    writeCount = 0;
}
```

这套自适应退避有一个容易被忽略的好处：它把“写不进去”的等待时间动态贴合了对端的真实消费速率——吞吐高时退避贴近 `300 µs` 保持高利用率，对端卡顿时退避放缓到 `2 ms` 或 `5 ms` 减少无谓空转唤醒。

- `handoff`：收到 `TakeOver` 接管指令时，先关旧 handle、保存 `handoffStateActor`，然后启动 `DEFAULT_HANDOFF_TIMEOUT = 2s` 定时器等待旧 `EndpointReader` 终止。如果 2 秒还没停掉，会先向旧 `ProtocolStateActor` 发一条 `Identify(HandoffStateActorBarrier)` 做顺序屏障，确保底层句柄状态清理完成再通知旧 reader 退出，杜绝并发读写同一份 `receiveBuffers`。

另外两个容易忽略的细节：

1. **捎带 ACK 与纯 ACK 兜底**：`EndpointWriter` 收到 `EndpointReader` 发来的 `OutboundAck(ack)` 后不会立刻单独发包，而是暂存到 `lastAck`，搭下一条业务消息的顺风车一并写进 `AckAndEnvelopeContainer` 的 field 1。只有超过 `system-message-ack-piggyback-timeout`（默认 `0.3s`）还没搭到顺风车时，`AckIdleCheckTimer` 才会触发 `trySendPureAck()`。
2. **序列化线程上下文与瞬态错误隔离**：在 `constructPdu` 序列化业务消息前后，会把当前 `localAddress` 塞进 `Serialization.currentTransportInformation`（`finally` 还原），这样消息内嵌套的本地 `ActorRef` 才能被序列化成完整远端地址。至于 `NotSerializableException`、`SerializationException` 或 `pduSize > maximumPayloadBytes()`，它们都被视为**瞬态关联错误（association remains live）**：记 error 日志（超限还会发布 `Dropped` 事件），但**绝不断开 TCP 连接**。

### 3.2 `EndpointReader` 的 `reading` / `notReading` 与 CAS 合并

[EndpointReader.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/EndpointReader.java) 启动时先从共享的 `receiveBuffers` 恢复同 UID 的 `ResendState` 并立刻 `deliverAndAck()`；停止时用 **CAS 循环（`putIfAbsent` / `replace` + `mergeFrom`）**把最新的 `ackedReceiveBuffer` 合并回 `receiveBuffers`，防止新旧 reader 交替时相互覆盖丢失已确认进度。

在 `reading` 态下收到 `StopReading` 会立即保存状态、切到 `notReading` 并回复 `StoppedReading`。在 `notReading` 态下：
- 到达的 **ACK 仍会立即转发**给 `ReliableDeliverySupervisor`（不耽误发端释放缓冲）；
- 到达的**非可靠普通消息**最多缓存在 `suspendedMessages` 中 `passive-connection-buffer-size`（默认 `128`）条，待 `ResumeReading` 回来时按序补派发，超出的直接丢弃并告警；
- 到达的系统消息直接忽略，等待发送端重传或由新接管的 reader 接收。

---

## 四、PhiAccrualFailureDetector 与 RemoteWatcher：概率故障检测与跨节点 DeathWatch

连接层能告诉你 TCP 断了，但对端 JVM Full GC、宿主机断电或路由器黑洞时，TCP 连接可能半天不报错。这时需要应用层的心跳与故障检测器。

### 4.1 Phi Accrual 的数学直觉

传统的固定超时检测器只有两个输出：存活 / 死亡。而 Hayashibara 等人提出的 Phi Accrual Failure Detector（[PhiAccrualFailureDetector.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/PhiAccrualFailureDetector.java)）输出一个连续的**怀疑值 $\phi$**：

$$\phi = -\log_{10}(1 - F(\Delta t))$$

这里 $F(\Delta t)$ 是基于历史心跳间隔均值 $\mu$ 与标准差 $\sigma$ 的累积分布函数（CDF），$\Delta t$ 是距上次心跳的耗时。当 $\phi = 1$ 时，误报概率约 10%；$\phi = 3$ 约 0.1%；默认阈值 `threshold = 10.0` 时误报概率极低（$10^{-10}$ 量级）。

看看源码里的核心近似实现（用 Logistic 函数高速逼近正态分布 CDF，避免昂贵的误差函数计算）：

```java
// 摘自 PhiAccrualFailureDetector.java
static double phi(long timeDiff, double mean, double stdDeviation) {
    double y = (timeDiff - mean) / stdDeviation;
    double e = Math.exp(-y * (1.5976 + 0.070566 * y * y));
    if (timeDiff > mean) {
        return -Math.log10(e / (1.0 + e));
    }
    return -Math.log10(1.0 - 1.0 / (1.0 + e));
}
```

这里有三个非常务实的工程设计：

1. **冷启动先验样本**：构造时会向不可变的 [HeartbeatHistory.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/HeartbeatHistory.java)（滑动窗口，默认上限 `max-sample-size = 200`）预先写入 `mean - stdDev` 和 `mean + stdDev` 两个样本（其中 `stdDev = mean / 4`），避免只有 1 个样本时方差为 0。
2. **双保险平滑**：计算 $\phi$ 时，传入的均值是 `history.mean() + acceptableHeartbeatPauseMillis`（默认额外宽容 `10s`），标准差被 `minStdDeviationMillis`（默认 `100ms`）托底，防止网络极稳时 $\sigma$ 过小导致一次几十毫秒的毛刺就飙高 $\phi$。
3. **无锁 CAS 与异常间隔不污染历史**：`heartbeat()` 通过 `AtomicReference<State>` 无锁更新；关键的是，**只有当前状态判定 `isAvailable(timestamp)` 时，才把本次间隔记入 `HeartbeatHistory`**——否则节点恢复时一次长达十几秒的暂停间隔会把均值永远拉偏。

### 4.2 `RemoteWatcher`：聚合式跨节点 DeathWatch

[RemoteWatcher.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteWatcher.java) 跑在 `InternalDispatcherId` 上，把原本“Actor 对 Actor”的跨节点 `Watch` 聚合成“节点对节点”的心跳：

```mermaid
sequenceDiagram
    participant W as "本地 Watcher"
    participant RAR as "RemoteActorRef"
    participant RW as "本地 RemoteWatcher"
    participant PRW as "远端 RemoteWatcher"
    participant E as "AddressTerminatedTopic"

    W->>RAR: Watch(watchee, watcher)
    RAR->>RW: WatchRemote(watchee, watcher)
    RW->>RW: 加入 watching / watcheeByNodes
    RW->>PRW: getContext().watch(watchee) (代理注册)

    loop heartbeat-interval (1s)
        RW->>PRW: Heartbeat
        PRW-->>RW: HeartbeatRsp(addressUid)
        Note over RW: 若 UID 变化则 reWatch(addr)
        RW->>RW: failureDetector.heartbeat(addr)
    end

    Note over RW: 若 reapUnreachable 发现 !isAvailable(addr)
    RW->>RW: remoteProvider.quarantine(addr, uid)
    RW->>E: publish(AddressTerminated(addr))
```

注意一个关键细节：如果某个节点刚启动，发出的第一个 `Heartbeat` 丢了，此时 `failureDetector.isMonitoring(addr)` 还是 `false`，检测器不会启动计时！所以 `RemoteWatcher` 在发首拍心跳时，会顺手调度一个 `ExpectedFirstHeartbeat(addr)`（默认 `expected-response-after = 1s`），时间一到如果还没收到回复，就人为补打一拍 `failureDetector.heartbeat(addr)`，把该节点正式纳入超时监控。

而在非集群模式下，`RemoteWatcher.shouldWatch` 默认返回 `remoteProvider.remoteSettings().UseUnsafeRemoteFeaturesWithoutCluster`（默认为 `false`），直接拒绝并打印警告；真正进入集群后，下一篇我们将看到的 `ClusterRemoteWatcher` 会继承它并接管集群成员感知。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [EndpointManager.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/EndpointManager.java) | `remote/.../remote/EndpointManager.scala` | `RemotingCommand`、`EndpointPolicy` 使用 `sealed interface` + `record`；保留 `#4494`/`#4495`/`#4531` quarantine/stale-UID fencing 与只读 `TakeOver` 交接顺序 |
| [ReliableDeliverySupervisor.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/ReliableDeliverySupervisor.java) | `remote/.../remote/Endpoint.scala`（`ReliableDeliverySupervisor`） | 拆分顶层类；保留 `active`/`gated`/`idle`/`flushWait` 与 `#4502` gated 读控制语义 |
| [EndpointWriter.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/EndpointWriter.java) | `remote/.../remote/Endpoint.scala`（`EndpointWriter`） | 保留自适应退避、`prioBuffer`、2s handoff 超时与 `HandoffStateActorBarrier`（`#4501`/`#4502`）；超限载荷发布 `Dropped` |
| [EndpointReader.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/EndpointReader.java) | `remote/.../remote/Endpoint.scala`（`EndpointReader`） | `reading`/`notReading` 被动缓冲与 `saveState()` CAS 合并 |
| [AckedSendBuffer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/AckedSendBuffer.java) | `remote/.../remote/AckedDelivery.scala`（`AckedSendBuffer`） | 不可变 Java `record`，`List.copyOf` 保障不可变快照 |
| [AckedReceiveBuffer.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/AckedReceiveBuffer.java) | `remote/.../remote/AckedDelivery.scala`（`AckedReceiveBuffer`） | 以 `TreeSet` + `unmodifiableNavigableSet` 替代 Scala `immutable.TreeSet` |
| [SeqNo.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/SeqNo.java) | `remote/.../remote/AckedDelivery.scala`（`SeqNo`） | Java `record` 实现 `Comparable<SeqNo>`，保留模 $2^{64}$ 回绕比较 |
| [PhiAccrualFailureDetector.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/PhiAccrualFailureDetector.java) | `remote/.../remote/PhiAccrualFailureDetector.scala` | `AtomicReference<State>` 无锁更新；Logistic 近似公式与上游一致 |
| [HeartbeatHistory.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/HeartbeatHistory.java) | `remote/.../remote/PhiAccrualFailureDetector.scala`（`HeartbeatHistory`） | 以 `ArrayDeque<Long>` 拷贝构建不可变窗口 |
| [RemoteWatcher.java](../../../tapio-remote/src/main/java/io/github/espen7/tapio/remote/RemoteWatcher.java) | `remote/.../remote/RemoteWatcher.scala` | `shouldWatch` 仅在启用 `use-unsafe-remote-features-outside-cluster` 时返回 `true`，集群下由 `ClusterRemoteWatcher` 覆写 |

> [!NOTE]
> `tapio-remote` 所有内部协议消息同样通过手写 `CodedInputStream`/`CodedOutputStream` 编解码（零 `protoc` 依赖），并且**未移植 Artery、SSL/TLS 与 JFR FlightRecorder**。

---

## 读完源码的实战直觉与避坑指南

1. **看见 `Quarantined` 日志别指望自动恢复**：`Gated` 5 秒后会自动重试，但 `Quarantined` 是硬隔离（默认保持 `2d`）。被隔离的进程必须**重启 ActorSystem 生成新的 UID** 才能重新入网，否则所有重连都会在握手阶段被 `DISASSOCIATE_QUARANTINED` 拒之门外。
2. **慎用高频率跨节点 `SystemMessage`（比如高频 Watch/Unwatch 瞬时 Actor）**：系统消息会被全部塞进 `AckedSendBuffer`（默认上限 `20000`），且在闪断时必须按序重传。一旦缓冲区被打爆，会直接触发 `ResendBufferCapacityReachedException` → `HopelessAssociation` → **整条节点间链路被隔离**。
3. **调优 Phi 检测器时优先调 `acceptable-heartbeat-pause`，而不是盲目拉高 `threshold`**：因为 $\phi$ 在尾部的增长是指数级的，把 `threshold` 从 `10` 调到 `12` 只增加很有限的宽容秒数；而 `acceptable-heartbeat-pause` 是线性平移 Logistic 曲线中心点，直接对应你愿意容忍的 JVM STW GC 或网络抖动时长。
4. **不要绕过 Cluster 单独依赖远程 Watch**：非集群模式下 `RemoteWatcher` 一旦判定对端不可达会直接 `quarantine` 对端并广播 `AddressTerminated`，没有全局成员共识，很容易在单边网络抖动时误杀对端。

---

到这里，我们已经打通了两台机器之间从字节流到可靠端点、从心跳检测到隔离墓碑的完整通道。但真正的多节点系统不能只靠两两之间的 `RemoteWatcher` 互相怀疑——当有 5 个、50 个甚至几百个节点时，谁来维护全局一致的成员视图？怎么在不引入 Raft/Paxos 选主开销的前提下收敛成员状态？下一篇，我们正式迈入 `tapio-cluster`，拆解它的核心监督树、向量时钟、Gossip 收敛引擎与成员状态机。

[返回总目录](README.md) | [上一篇：08 · Classic Remoting（上）](08-remoting-transport-and-protocol.md) | [下一篇：10 · Cluster 核心（上）](10-cluster-gossip-and-membership.md)
