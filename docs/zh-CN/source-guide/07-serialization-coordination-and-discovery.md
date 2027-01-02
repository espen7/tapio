[返回总目录](README.md) | [上一篇：06 · 可观测与优雅退场](06-eventstream-logging-and-coordinated-shutdown.md) | [下一篇：08 · Classic Remoting（上）](08-remoting-transport-and-protocol.md)

# 07 · 走向分布式的三块基石：Serialization、Lease SPI 与 Service Discovery

在单机 JVM 里，消息是内存引用、互斥靠单机状态、地址就是 `/user/foo`。一旦跨出进程边界进入 Remoting 和 Cluster，这三个前提全部失效：消息必须变成跨版本可解析的字节流；网络分区时必须有外部仲裁者防止双主脑裂；动态扩缩容的容器环境中必须能动态发现种子节点。

Tapio 在进入 `tapio-remote` 和 `tapio-cluster` 之前，把这三块基础契约清晰地切进了三个独立边界：`tapio-actor` 的 `serialization` 包、`tapio-coordination` 模块和 `tapio-discovery` 模块。

## 带着问题读源码

1. **一个类同时实现了多个接口、又继承了父类，序列化器查找时到底按什么规则裁决？** 以及为什么一个本地 `ActorRef` 序列化发给远端后，对方能神奇地知道"怎么回信给我"？
2. **为什么默认一定要禁用 Java 序列化（`allow-java-serialization = off`）？** `DisabledJavaSerializer` 是怎么做到既拦住流量又不破坏序列化器 ID 注册表的？
3. **同样是"协调"和"发现"，为什么 Tapio 把 `Lease` 和 `ServiceDiscovery` 设计成极薄的抽象基类 + 配置驱动插件，而不直接绑定 etcd/Kubernetes？**

---

## 一、Serialization：契约、查找算法与传输上下文

### 1. 三层序列化契约

`tapio-actor` 的序列化子系统由 `library-extensions` 自动加载 [SerializationExtension.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/SerializationExtension.java) 激活（保留 `MODULE$ = INSTANCE` 字段以兼容动态单例读取）。面向实现的契约分为三层：

- [Serializer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/Serializer.java)：定义 `identifier()`（`0`~`40` 保留给 Tapio 内部使用，如 `JavaSerializer = 1`、`ByteArraySerializer = 4`、`LongSerializer = 18`、`IntSerializer = 19`、`StringSerializer = 20`、`BooleanSerializer = 35`）、`toBinary(Object)`、`includeManifest()` 和 `fromBinary(byte[], Class<?>)`。
- [SerializerWithStringManifest.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/SerializerWithStringManifest.java)：把 `includeManifest()` 锁死为 `true`，要求用**字符串 manifest**（而非 Java `Class` 全名）标识消息类型。这是滚升协议演化的关键：老版本改了包名或类结构，只要字符串 manifest 不变，反序列化端就能按旧格式兼容解析，也避免了 `Class.forName` 带来的任意类加载风险。
- [ByteBufferSerializer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/ByteBufferSerializer.java)：可选的零拷贝扩展接口，直接读写 `java.nio.ByteBuffer`。当 [Serialization.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/Serialization.java) 执行 `deserializeByteBuffer` 时，若目标实现该接口就直接透传 `ByteBuffer`，跳过一次 `byte[]` 拷贝。

```mermaid
flowchart TD
    In["findSerializerFor(obj)"] --> IsNull{"obj == null?"}
    IsNull -->|"是"| NullSer["NullSerializer.INSTANCE"]
    IsNull -->|"否"| Cache{"serializerMap 缓存命中?"}
    Cache -->|"命中"| Hit["直接返回 Serializer"]
    Cache -->|"未命中"| Scan["按有序 bindings 筛选 isAssignableFrom(clazz)"]
    Scan --> Empty{"候选为空?"}
    Empty -->|"是"| Err["抛 NotSerializableException"]
    Empty -->|"否"| Unique{"唯一候选 / 同线继承链 / 同序列化器?"}
    Unique -->|"是"| Pick1["取首位最具体绑定"]
    Unique -->|"否"| FilterJava["剔除 JavaSerializer / DisabledJavaSerializer"]
    FilterJava --> Left{"剩余非空?"}
    Left -->|"否"| Err2["抛 NotSerializableException (多个 JavaSerializer)"]
    Left -->|"是"| Pick2["非唯一时打 WARNING，取首个"]
    Pick1 --> Save["putIfAbsent 写入 serializerMap 并按需告警"]
    Pick2 --> Save
```

### 2. 绑定排序与唯一性判定

很多人误以为 `serialization-bindings` 是按配置文件顺序匹配的，实际上 `Serialization.sort` 在初始化时做了一次**拓扑插入排序**：遍历 `rawBindings` 时，只要发现已有条目的类是新条目的父类/接口（`buf.get(i).clazz().isAssignableFrom(ca.clazz())`），就把更具体的子类插在它前面。

运行期 `serializerFor(Class<?>)` 会把所有匹配的绑定收集到 `possibilities`，然后走 `isUniquePossibility`：

- 只有 1 个候选，或所有候选都指向同一个序列化器实例，或所有候选都可赋值给首位（即单线继承链），则直接取首位；
- 如果出现多接口交叉冲突（比如一个类同时实现 `Serializable` 和自定义标记接口），先剔除 `JavaSerializer` 和 `DisabledJavaSerializer`——**自定义序列化器优先级天然高于 Java 序列化**；
- 如果依然有多个不同的非 Java 序列化器，打一条 WARNING 日志并取第一个；如果全都是 Java 序列化器，则直接抛出 `NotSerializableException`。

对应的核心排序与匹配骨架如下（摘录自 [Serialization.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/Serialization.java#L698-L716)）：

```java
private static List<ClassSerializer> sort(List<ClassSerializer> in) {
    List<ClassSerializer> buf = new ArrayList<>(in.size());
    for (ClassSerializer ca : in) {
        int insertIdx = -1;
        for (int i = 0; i < buf.size(); i++) {
            if (buf.get(i).clazz().isAssignableFrom(ca.clazz())) {
                insertIdx = i;
                break;
            }
        }
        if (insertIdx == -1) {
            buf.add(ca);
        } else {
            buf.add(insertIdx, ca);
        }
    }
    return Collections.unmodifiableList(buf);
}
```

另外注意 `Serialization.serializerOf` 实例化自定义序列化器时，会按固定顺序尝试 5 种构造器签名：`(ExtendedActorSystem)` → `(ActorSystem)` → `()` → `(ExtendedActorSystem, String)` → `(ActorSystem, String)`，其中末尾的 `String` 是配置中的绑定别名（alias）。若 `serialization-bindings` 里某个绑定值为 `"none"`，则视为显式跳过绑定（常用于屏蔽父类默认绑定）。

此外，在 `getSerializerById(int id)` 热路径上，`Serialization` 维护了一个长度为 `1024` 的数组 `quickSerializerByIdentity`，ID 在 `[0, 1024)` 范围内的内部/常见序列化器直接数组下标命中，超过范围才回退到 `serializerByIdentity` 哈希表；反序列化路径还包裹了 [NestedDeserialization.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/NestedDeserialization.java) 的线程局部深度计数（默认 `tapio.actor.serialization-max-nesting-depth = 32`），防止恶意嵌套载荷引发栈溢出。

### 3. `currentTransportInformation`：让本地 `ActorRef` 带上远端地址

在单机系统里，本地 Actor 的路径是 `tapio://sys/user/worker`，根本没有 host 和 port。如果直接把这个字符串发给远端节点，远端根本回不了信！

[Serialization.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/Serialization.java#L128-L169) 通过 `public static final ThreadLocal<Information> currentTransportInformation` 解决这个问题（`Information` 是 `record Information(Address address, ActorSystem system)`）：

```java
public static String serializedActorPath(ActorRef actorRef) {
    ActorPath path = actorRef.path();
    ExtendedActorSystem originalSystem = actorRef instanceof ActorRefWithCell refWithCell
            ? (ExtendedActorSystem) refWithCell.underlying().system()
            : null;
    Information info = currentTransportInformation.get();
    if (info == null) {
        if (originalSystem == null) {
            return path.toSerializationFormat();
        }
        try {
            return path.toSerializationFormatWithAddress(originalSystem.provider().getDefaultAddress());
        } catch (Throwable t) {
            if (!NonFatal.apply(t)) throw t;
            return path.toSerializationFormat();
        }
    }
    if (originalSystem == null || originalSystem.equals(info.system())) {
        return path.toSerializationFormatWithAddress(info.address());
    }
    ActorRefProvider provider = originalSystem.provider();
    Address external = provider.getExternalAddressFor(info.address()).orElseGet(provider::getDefaultAddress);
    return path.toSerializationFormatWithAddress(external);
}
```

每次 `serialize`、`deserialize` 或显式调用 `withTransportInformation` 时，都会把当前 `ActorSystem` 的传输地址压入线程局部变量并在 `finally` 中恢复。这样当任何自定义序列化器内部调用 `Serialization.serializedActorPath(ref)` 时，本地引用会自动拼接上本机对外可达的 `host:port`（甚至跨系统引用时还会经 `getExternalAddressFor` 计算对应外部地址），远端拿到后就能直接反序列化成 `RemoteActorRef` 并回信。

```mermaid
sequenceDiagram
    participant Net as 节点 A 发送线程
    participant SerA as Serialization (节点 A)
    participant Wire as 网络字节流
    participant SerB as Serialization (节点 B)

    Net->>SerA: serialize(msg)（压入 currentTransportInformation = hostA:portA）
    SerA->>SerA: 业务序列化器调用 serializedActorPath(localWorkerRef)
    Note over SerA: 自动补全地址 tapio://sys@hostA:portA/user/worker
    SerA-->>Wire: bytes + serializerId + manifest
    Wire->>SerB: deserialize(bytes, serializerId, manifest)
    Note over SerB: 解析路径得到指向节点 A 的 RemoteActorRef
    SerB-->>SerB: 远端 Actor 直接 reply.tell(..., sender) 即可回信
```

### 4. 默认禁用 Java 序列化的双保险

`tapio-actor/src/main/resources/reference.conf` 默认设置 `tapio.actor.allow-java-serialization = off`。但注意 [reference.conf](../../../tapio-actor/src/main/resources/reference.conf#L38-L55) 里依然保留了 `java = "io.github.espen7.tapio.serialization.JavaSerializer"` 和 `"java.io.Serializable" = java`！

秘密就在 `Serialization` 构造阶段：当 `AllowJavaSerialization` 为 `false` 时，它会自动把 `JavaSerializer`（含通过 `SerializationSetup` 编程式注册的实例）替换成 [DisabledJavaSerializer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/DisabledJavaSerializer.java)。`DisabledJavaSerializer` 巧妙地**继承了相同的 `identifier = 1`**（读取 `JavaSerializer.class` 在配置里的 ID），并且在 `toBinary` / `fromBinary` 里打印清晰的 WARNING 后抛出零栈开销的 `NoStackTrace` 单例异常 `IllegalSerialization` / `IllegalDeserialization`。这样既堵死了性能差、易被反序列化 gadget 攻击的 Java 原生流，又能让远端发来的 `serializerId = 1` 报文给出精准的拒绝诊断，而不是莫名其妙报 `"Cannot find serializer with id [1]"`。

至于确实显式开启了 `allow-java-serialization = on` 的场景，[JavaSerializer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/JavaSerializer.java) 还会通过 `currentSystem`（另一个 `ThreadLocal`）和 `ClassLoaderObjectInputStream` 支持自定义 `readObject` / `writeObject` 在反序列化期间拿到所属 `ExtendedActorSystem`。

---

## 二、`tapio-coordination`：`Lease` SPI 如何成为防脑裂的统一基座

在分布式集群里，Gossip 协议只能给出**最终一致**的成员视图，却无法独自解决网络分区：如果 5 节点集群被切成 2 vs 3，甚至 2 vs 2，单纯靠本地心跳超时裁决，两边都可能以为自己才是活着的集群。Split Brain Resolver（`LeaseMajority`）、`ClusterSingleton` 和 `ClusterSharding` 的防双主保护，全部压在同一个极简 SPI 上——`tapio-coordination`。

```mermaid
classDiagram
    class Lease {
        <<abstract>>
        -LeaseSettings settings
        +getSettings() LeaseSettings
        +acquire()* CompletionStage~Boolean~
        +acquire(leaseLostCallback)* CompletionStage~Boolean~
        +release()* CompletionStage~Boolean~
        +checkLease()* boolean
    }
    class LeaseProvider {
        <<Extension>>
        -ConcurrentHashMap~LeaseKey, Lease~ leases
        +get(ActorSystem)$ LeaseProvider
        +getLease(leaseName, configPath, ownerName) Lease
    }
    class LeaseSettings {
        +leaseName() String
        +ownerName() String
        +timeoutSettings() TimeoutSettings
        +leaseConfig() Config
    }
    class TimeoutSettings {
        +getHeartbeatInterval() Duration
        +getHeartbeatTimeout() Duration
        +getOperationTimeout() Duration
        +create(Config)$ TimeoutSettings
    }
    class LeaseUsageSettings {
        +leaseImplementation() String
        +getLeaseRetryInterval() Duration
        +getLeaseName() String
    }

    LeaseProvider --> Lease : "按 (leaseName, configPath, ownerName) 缓存"
    LeaseProvider ..> LeaseSettings : "构造"
    LeaseSettings --> TimeoutSettings : "包含"
    Lease --> LeaseSettings : "持有"
```

逐个看核心类的设计用意：

- [Lease.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/Lease.java)：只有四个核心操作——
  1. `acquire()` 与 `acquire(Consumer<Optional<Throwable>> leaseLostCallback)`：异步尝试抢占租约（成功返回 `true`，被他人持有返回 `false`）。**关键在于回调 `leaseLostCallback`**：后端（如 Kubernetes Lease 或 etcd）续约失败时，必须主动回调持有者，让上层 Singleton 或 Shard 立刻自停交出写权，而不必等下一次业务请求触发。
  2. `release()`：主动释放租约，加速故障切换或优雅停机交接。
  3. `checkLease()`：同步读取本地租约健康状态（**不得发起阻塞网络 I/O**），供 SBR 或高频检查路径快速确认"我现在是否仍确定持有租约"。
- [LeaseProvider.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/LeaseProvider.java)：是一个 `ActorSystem` 扩展。它以 `(leaseName, configPath, ownerName)` 为缓存键（`LeaseKey` record）管理租约单例；实例化时读取 `configPath` 并 `withFallback` 到 `tapio.coordination.lease`，要求 `lease-class` 非空，然后依次尝试反射 `(LeaseSettings, ExtendedActorSystem)` 双参构造和 `(LeaseSettings)` 单参构造。注意它**仅捕获 `NoSuchMethodException` 才回退单参构造**，避免把双参构造器内部抛出的配置错误掩盖掉。
- [TimeoutSettings.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/TimeoutSettings.java)：默认配置来自 `tapio-coordination/src/main/resources/reference.conf`（`heartbeat-timeout = 120s`、`heartbeat-interval = 12s`、`lease-operation-timeout = 5s`）。在 `create(Config)` 中有一条硬约束：**如果 `heartbeat-interval >= heartbeat-timeout / 2` 直接抛 `IllegalArgumentException`**；如果配置把 `heartbeat-interval` 留成空字符串 `""`，则自动按 `max(heartbeat-timeout / 10, 5s)` 推导。
- [LeaseUsageSettings.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/LeaseUsageSettings.java)：是面向 Cluster 上层组件（Singleton / Sharding）的配置载体，保存 `leaseImplementation`（配置路径）、`leaseRetryInterval`（抢锁失败重试间隔）和可选自定义 `leaseName`。

> [!NOTE]
> Tapio 是纯 Java API，因此没有像 Pekko 上游那样维护 `scaladsl.Lease` + `javadsl.Lease` + Adapter 三套层叠包装，而是直接将唯一的抽象类 `Lease` 和 `LeaseProvider` 放在 `io.github.espen7.tapio.coordination.lease` 包中。

---

## 三、`tapio-discovery`：动态寻址、`Lookup` 与链式回退

在 Kubernetes 或云原生环境里，节点的 IP 是动态分配的，不能写死在 `seed-nodes` 里。`tapio-discovery` 提供了一个极简异步发现层：

- [Discovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/Discovery.java)：扩展入口。无参 `discovery()` 读取 `tapio.discovery.method`（默认是占位符 `"<method>"`，若未配置会直接抛 `IllegalArgumentException` 提醒配置如 `'config'` 或 `'kubernetes-api'`）。`loadServiceDiscovery(method)` 则按 `tapio.discovery.<method>.class` 读取类名，缓存于 `ConcurrentHashMap`，并依次尝试 `(ExtendedActorSystem)`、`(ActorSystem)` 和无参构造。
- [ServiceDiscovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/ServiceDiscovery.java)：定义异步接口 `lookup(Lookup lookup, Duration resolveTimeout)` 返回 `CompletionStage<Resolved>`（其中 `Resolved` 和 `ResolvedTarget` 均实现 `NoSerializationVerificationNeeded`，`Resolved` 还实现 `DeadLetterSuppression`）。字符串重载 `lookup(String serviceName, Duration resolveTimeout)` 会自动探测 `Lookup.isValidSrv(serviceName)`，命中则先走 `parseSrv` 解析。
- [Lookup.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/Lookup.java)：查询描述符，支持 RFC 2782 SRV 格式 `_portName._protocol.serviceName` 解析（同时校验域名合法性）。它有一个特别值得注意的语义细节——**`discardCache` 字段故意不参与 `equals` 和 `hashCode`！** 这在代码注释和实现中都与 Pekko 上游严格一致，因为缓存键只由 `(serviceName, portName, protocol)` 决定，`withDiscardCache()` 只是给后端一个"跳过缓存、强制重查"的动作提示。

```java
// Lookup.java 摘录
private static final Pattern SRV_QUERY = Pattern.compile("^_(.+?)\\._(.+?)\\.(.+?)$");
private static final Pattern DOMAIN_NAME = Pattern.compile(
        "^((?![0-9-])[A-Za-z0-9-]{1,63}(?<!-))((\\.(?![0-9-])[A-Za-z0-9-]{1,63}(?<!-)))*$");

public static Lookup parseSrv(String str) {
    if (str == null) {
        throw new NullPointerException("Unable to create Lookup from passed SRV string. Passed value is 'null'");
    }
    Matcher matcher = SRV_QUERY.matcher(str);
    if (matcher.matches() && validDomainName(matcher.group(3))) {
        return create(matcher.group(3)).withPortName(matcher.group(1)).withProtocol(matcher.group(2));
    }
    throw new IllegalArgumentException("Unable to create Lookup from passed SRV string, invalid format: " + str);
}
```

只要输入满足 `_tapio-mgmt._tcp.my-cluster.svc.cluster.local`，`parseSrv` 就会把它拆解为 `serviceName = "my-cluster.svc.cluster.local"`、`portName = "tapio-mgmt"`、`protocol = "tcp"`。

### 两个内置实现：`config` 与 `aggregate`

- [ConfigServiceDiscovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/config/ConfigServiceDiscovery.java)：面向本地开发或静态部署，启动时通过 `ConfigServicesParser` 解析 `tapio.discovery.config.services-path`（默认 `"tapio.discovery.config.services"`），查询时直接返回 `CompletableFuture.completedFuture(...)`。
- [AggregateServiceDiscovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/aggregate/AggregateServiceDiscovery.java)：按 `tapio.discovery.aggregate.discovery-methods` 的顺序串联多个发现实现（空列表构造时直接拒绝）。核心逻辑在 `lookupSequential` 里（摘录自 [AggregateServiceDiscovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/aggregate/AggregateServiceDiscovery.java#L58-L86)）：

```java
private CompletionStage<Resolved> lookupSequential(int index, Lookup lookup, Duration resolveTimeout) {
    NamedDelegate current = delegates.get(index);
    if (index == delegates.size() - 1) {
        log.debug("Looking up [{}] with [{}]", lookup, current.method());
        return current.discovery().lookup(lookup, resolveTimeout);
    }
    log.debug("Looking up [{}] with [{}]", lookup, current.method());
    return current.discovery().lookup(lookup, resolveTimeout).handleAsync((resolved, failure) -> {
        if (failure != null) {
            Throwable cause = failure instanceof java.util.concurrent.CompletionException && failure.getCause() != null
                    ? failure.getCause()
                    : failure;
            if (!io.github.espen7.tapio.util.NonFatal.apply(cause)) {
                if (cause instanceof Error error) {
                    throw error;
                }
                io.github.espen7.tapio.actor.ActorCell.throwUnchecked(cause);
            }
            log.error(cause, "[{}] Service discovery failed. Trying next discovery method", current.method());
            return lookupSequential(index + 1, lookup, resolveTimeout);
        }
        if (resolved.addresses().isEmpty()) {
            log.debug("Method [{}] returned no ResolvedTargets, trying next", current.method());
            return lookupSequential(index + 1, lookup, resolveTimeout);
        }
        return CompletableFuture.completedFuture(resolved);
    }, ec).thenCompose(stage -> stage);
}
```

只要前一个实现**抛出非致命异常**，或者**返回的 `addresses()` 为空列表**，它就会自动在 `internalDispatcher` 上回退到下一个发现方法，直到拿到首个非空结果或到达链尾（链尾原样透传结果/异常）。典型用法是在混合部署或迁移期配置 `["kubernetes-api", "config"]`，无缝衔接动态发现与静态兜底。

---

## 对照 Apache Pekko 上游（基线 `77c49de966`）

| Tapio 类（相对路径） | Apache Pekko 上游对应文件 | Java 25 适配与已知差异 |
| --- | --- | --- |
| [Serialization.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/Serialization.java) | `actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala` | 新增 `NestedDeserialization` 防护；保留 `quickSerializerByIdentity[1024]` 与 `currentTransportInformation` |
| [SerializationExtension.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/SerializationExtension.java) | `actor/src/main/scala/org/apache/pekko/serialization/SerializationExtension.scala` | 保留 `MODULE$ = INSTANCE` 供 `library-extensions` 动态读取 |
| [Serializer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/Serializer.java) | `actor/src/main/scala/org/apache/pekko/serialization/Serializer.scala` | 纯 Java 接口，拆出独立顶层文件 |
| [SerializerWithStringManifest.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/SerializerWithStringManifest.java) | `actor/src/main/scala/org/apache/pekko/serialization/Serializer.scala` | 拆分为独立抽象基类，`includeManifest()` 与 `fromBinary(byte[], Class<?>)` 为 `final` |
| [ByteBufferSerializer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/ByteBufferSerializer.java) | `actor/src/main/scala/org/apache/pekko/serialization/Serializer.scala` | 独立接口，提供 `ByteBuffer` 零拷贝路径 |
| [JavaSerializer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/JavaSerializer.java) | `actor/src/main/scala/org/apache/pekko/serialization/Serializer.scala` | 禁用状态下构造即抛 `JavaSerializationException`；异常通过 `throwUnchecked` 直抛 |
| [DisabledJavaSerializer.java](../../../tapio-actor/src/main/java/io/github/espen7/tapio/serialization/DisabledJavaSerializer.java) | `actor/src/main/scala/org/apache/pekko/serialization/Serializer.scala` | 独立为顶层文件；保留与 `JavaSerializer` 相同的 `identifier`，抛共享 `NoStackTrace` 异常 |
| [Lease.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/Lease.java) | `coordination/src/main/scala/org/apache/pekko/coordination/lease/javadsl/Lease.scala` | 合并双 DSL 为单一纯 Java 抽象类，直接置于 `lease` 包下 |
| [LeaseProvider.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/LeaseProvider.java) | `coordination/src/main/scala/org/apache/pekko/coordination/lease/javadsl/LeaseProvider.scala` | 合并双 DSL；仅捕获 `NoSuchMethodException` 回退单参构造，空 `lease-class` 快速失败 |
| [LeaseSettings.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/LeaseSettings.java) | `coordination/src/main/scala/org/apache/pekko/coordination/lease/LeaseSettings.scala` | 纯 Java 不可变值对象 |
| [LeaseUsageSettings.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/LeaseUsageSettings.java) | `coordination/src/main/scala/org/apache/pekko/coordination/lease/LeaseUsageSettings.scala` | 保留 `@InternalApi` 3 参构造及 `withLeaseName` |
| [TimeoutSettings.java](../../../tapio-coordination/src/main/java/io/github/espen7/tapio/coordination/lease/TimeoutSettings.java) | `coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala` | `create(Config)` 校验 `heartbeat-interval < heartbeat-timeout / 2` |
| [Discovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/Discovery.java) | `discovery/src/main/scala/org/apache/pekko/discovery/Discovery.scala` | 仅按 `tapio.discovery.<method>.class` 加载，无 `kubernetes-api` 实现 |
| [ServiceDiscovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/ServiceDiscovery.java) | `discovery/src/main/scala/org/apache/pekko/discovery/ServiceDiscovery.scala` | `Resolved` 与 `ResolvedTarget` 使用 Java `record` |
| [Lookup.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/Lookup.java) | `discovery/src/main/scala/org/apache/pekko/discovery/ServiceDiscovery.scala` | 拆分顶层类，支持 `parseSrv`/`isValidSrv` 与不参与 `equals`/`hashCode` 的 `discardCache` |
| [ConfigServiceDiscovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/config/ConfigServiceDiscovery.java) | `discovery/src/main/scala/org/apache/pekko/discovery/config/ConfigServiceDiscovery.scala` | 静态 HOCON 解析返回已完成 `CompletableFuture` |
| [AggregateServiceDiscovery.java](../../../tapio-discovery/src/main/java/io/github/espen7/tapio/discovery/aggregate/AggregateServiceDiscovery.java) | `discovery/src/main/scala/org/apache/pekko/discovery/aggregate/AggregateServiceDiscovery.scala` | 先解包 `CompletionException` 再判 `NonFatal`；空方法列表构造时抛异常 |

---

## 读完源码的实战直觉与避坑指南

1. **自定义协议优先实现 `SerializerWithStringManifest`，且 ID 选在 `> 40`**：`0`~`40` 是 Tapio/Pekko 保留区间，自定义序列化器冲突会导致启动期直接抛 `IllegalArgumentException`。同时尽量避免把通用父接口（如 `Serializable` 或 `Object`）绑给自定义序列化器，防止与框架内置消息产生绑定冲突。
2. **自定义序列化器里序列化 `ActorRef` 务必走 `Serialization.serializedActorPath`**：千万别手写 `actorRef.path().toString()`——本地引用没有地址，跨节点后会彻底丢失回信路径。单测直接调序列化器时记得包一层 `Serialization.withTransportInformation(system, ...)`。
3. **实现自定义 `Lease` 时，绝不要在 `checkLease()` 里发网络请求**：`checkLease()` 是给 SBR、Singleton 等组件同步高频校验用的，必须读取本地内存中的续约状态（并在失租时主动触发 `leaseLostCallback`）。
4. **`tapio.discovery.aggregate` 里的异常会静默降级，务必盯紧错误日志**：虽然前一个发现源报错时会无缝回退到下一个，但如果主发现源配置错误或权限失效，线上可能长期跑在兜底的静态配置上而浑然不觉；监控告警里记得盯住 `"[...] Service discovery failed. Trying next discovery method"`。

---

至此，序列化协议、外部租约和服务发现这三块分布式地基全部就位。从下一篇开始，我们正式打开网络大门，进入 `tapio-remote` 模块，看 Classic Remoting 如何基于 Netty 4.2 建立传输管道、编码信封并处理连接生命周期。

[返回总目录](README.md) | [上一篇：06 · 可观测与优雅退场](06-eventstream-logging-and-coordinated-shutdown.md) | [下一篇：08 · Classic Remoting（上）](08-remoting-transport-and-protocol.md)
