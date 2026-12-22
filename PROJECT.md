# PROJECT.md — JMQTT 项目全景

> 面向 AI Agent 和新成员。读完本文后你应该能在 30 分钟内理解：项目要做什么、核心调用链怎么走、改代码时哪里最容易踩坑。

---

## 1. 项目目标

**JMQTT** 是一个**去中心化分布式 MQTT Broker**。

- **核心零 Spring**：jmqtt-core 是纯 Java 21 + Netty + Apache Ignite；Spring 仅作为可选的 starter / server 集成层
- **4 个子模块**：`jmqtt-core`（Broker 主体）、`jmqtt-springboot-starter`（自动装配 + Web API）、`jmqtt-springboot-server`（Spring Boot 启动入口）、`jmqtt-test`（测试客户端）
- **双入口**：`JmqttBroker.main()` 独立启动 / `JmqttApplication` Spring Boot 启动
- **Ignite 分布式存储**：会话、订阅、消息、用户、配置统一放 Ignite 缓存（原生持久化），无需外部数据库
- **全 Virtual Thread**：Netty handler 层每报文一个 VT，消息分发用 VT Executor
- **协议覆盖**：MQTT 3.1 / 3.1.1 / 5.0，版本差异通过 `Mqtt_3_4_xxx` / `Mqtt_5_xxx` 继承体系处理

**当前完成度**：核心消息链路完整；集群基于 Ignite 缓存 + ContinuousQuery + messaging 实现会话/订阅同步与跨节点消息转发；定时调度、延迟发布、TopicAlias、SCRAM、QUIC 均已实现。

---

## 2. 启动时序（完整调用链）

```
JmqttBroker.main(String[] args)  [或 Spring Boot JmqttApplication]
  └─ JmqttBroker.start(args)
       ├─ [1] 加载 jmqtt.yml → JmqttConfig（broker / netty / cluster 三段）
       ├─ [2] new JmqttBroker(config) — 构造期完成：
       │      ├─ new DefaultSubscriptionTreeMatcher()      订阅树
       │      ├─ new LocalSessionStore(matcher, maxOfflineMsgNum)
       │      ├─ new LocalMessageStore()
       │      ├─ new DefaultJmqttAuth(brokerConfig)        认证 + SCRAM
       │      ├─ new MessageDispatcher(...)                LinkedBlockingQueue + VT Executor
       │      ├─ new DefaultChannelEventListener(...)
       │      ├─ new NettyServer(nettyConfig, listener)
       │      ├─ registerCtrl() — 注册 11 个 Ctrl 到 JmqttContext 静态 Map
       │      │    CONNECT / AUTH / DISCONNECT / PINGREQ / PUBLISH /
       │      │    PUBACK / PUBREC / PUBREL / PUBCOMP / SUBSCRIBE / UNSUBSCRIBE
       │      └─ JmqttContext.setBroker(this)
       └─ [3] broker.startup()
              ├─ JmqttCluster.start(clusterConfig, brokerConfig)
              │    ├─ createIgnite() → Ignition.start(cfg)
              │    │    ├─ TcpDiscoverySpi（发现端口 port）
              │    │    ├─ TcpCommunicationSpi（通信端口 communicationPort，默认 port+1）
              │    │    ├─ DataStorageConfiguration（hot/warm/cold/volatile_ region）
              │    │    └─ 激活集群 + 手动 setBaselineTopology(在线节点)
              │    ├─ ClusterUserStore.init()              用户缓存
              │    ├─ getOrCreateCache × 8                 session/subscription/索引×2/retain/will/offlineMsg/scheduleTask
              │    ├─ syncSubscriptionTreeFromCache()      全量装载订阅树（先 rebalance().get()）
              │    ├─ registerSubscriptionCacheListener()  ContinuousQuery 订阅同步
              │    └─ ClusterMessageDispatcher.start()     ignite.message() 收发
              ├─ jmqttAuth.onClusterReady()                seed 默认用户到 jmqtt-user
              ├─ ConfigSync.syncGlobalConfig()             集群统一配置
              ├─ messageDispatcher.start()
              ├─ TimerUtil.start() → ScheduleTaskScheduler
              └─ NettyServer.start() → TCP(1883) / WS(1884) / SSL(8883) / SSL-WS(8884) / QUIC(可选)
```

**关闭时序**（Virtual Thread shutdown hook 触发）：

```
JmqttBroker.shutdown()
  1. nettyServer.stop()       → 停止接收新连接，关闭 channel
  2. TimerUtil.stop()         → scheduleTimer.stop()
  3. messageDispatcher.stop() → pollThread 退出
  4. JmqttCluster.shutdown()  → 关 ContinuousQuery cursor + Ignite.close()（AtomicBoolean 守卫并发关闭）
```

---

## 3. 报文处理调用链（以 PUBLISH 为例）

```
┌─ Netty Server ─────────────────────────────────────────────────┐
│  MqttDecoder → MqttPublishMessage                               │
│       ↓                                                         │
│  NettyMqttHandler.channelRead0(ctx, msg)                        │
│       ↓                                                         │
│  Thread.startVirtualThread(() -> {                               │
│      JmqttContext.getCtrl(MqttMessageType.PUBLISH)              │
│          .processCtrl(ctx, msg)                                │
│  })                                                             │
└─────────────────────────────────────────────────────────────────┘
       ↓
┌─ Ctrl 层 ──────────────────────────────────────────────────────┐
│  PublishCtrl.processCtrl(ctx, msg)                              │
│    ├─ BaseCtrl.preCheck() 认证 + Keepalive + Topic 合法性        │
│    └─ handler.message(ctx, msg)                                 │
│          ↓                                                      │
│       MqttVersion.protocolLevel() → 查表                        │
│          v4 → new Mqtt_3_4_message().dispatcherMessage(...)    │
│          v5 → new Mqtt_5_message().dispatcherMessage(...)       │
│                ↑ extends Mqtt_3_4_message                       │
└─────────────────────────────────────────────────────────────────┘
       ↓
┌─ 版本差异化层 ─────────────────────────────────────────────────┐
│  Mqtt_3_4_message / Mqtt_5_message                              │
│    ├─ QoS 0：直接 dispatcherMessage → MessageDispatcher.accept   │
│    ├─ QoS 1：cacheInboundMsg(PUBACK msgId) → dispatcherMessage  │
│    │         → ReceiveMaximumManager.acquireInbound → write      │
│    └─ QoS 2：existInboundMsg 前置检查                           │
│              ├─ 新消息 → acquireInbound → cacheInbound → PUBREC  │
│              └─ 重发 → 只回 PUBREC（不 acquire）                 │
└─────────────────────────────────────────────────────────────────┘
       ↓
┌─ 消息分发层 ───────────────────────────────────────────────────┐
│  MessageDispatcher.accept(Message)                             │
│    ├─ sessionStore.getSubscriptions(topic)                     │
│    ├─ subscriptionMatcher.match(topic) → List<Subscription>     │
│    ├─ 多订阅者时 message.copy()                                 │
│    └─ 对每个 Subscription：                                    │
│         qos = Math.min(qos, subscription.maxQos)                │
│         if (qos > 0 && mqtt5) {                                 │
│           ReceiveMaximumManager.acquireOutbound → 失败入队 waitQueue│
│           sessionStore.cacheOutboundMsg(clientId, msg)          │
│         }                                                       │
│         clientSession.getCtx().writeAndFlush(message)           │
└─────────────────────────────────────────────────────────────────┘
       ↓
┌─ PUBACK / PUBREC / PUBREL / PUBCOMP 回调链 ────────────────────┐
│  PubAckCtrl → releaseOutboundMsg → receiveMaximum.releaseOutbound│
│  PubRecCtrl → releaseOutboundMsg → cacheOutboundSecMsgId → PUBREL│
│  PubRelCtrl → releaseInboundMsg → receiveMaximum.releaseInbound│
│  PubCompCtrl → releaseOutboundSecMsgId → receiveMaximum.releaseOutbound│
└─────────────────────────────────────────────────────────────────┘
```

---

## 4. 高频改动区（热路径）

| 区域 | 文件 | 什么时候改 | 风险 |
|------|------|----------|------|
| **报文处理 Ctrl** | `mqtt/control/PublishCtrl.java` 等 10 个 | 新增/修改 MQTT 报文处理逻辑 | 容易破坏版本分流 |
| **版本差异化** | `mqtt/control/handler/Mqtt_3_4_message.java` / `Mqtt_5_message.java` | 协议升级、QoS 流程变更 | 必须保持幂等和 acquire/release 配对 |
| **配额管理** | `mqtt/helper/ReceiveMaximumManager.java` | MQTT 5 Receive Maximum 变更 | CAS 原子性不能破坏，泄漏会静默累积 |
| **消息分发** | `mqtt/control/dispatcher/MessageDispatcher.java` | 路由规则、批量策略 | pollThread 退出条件必须覆盖所有路径 |
| **会话存储** | `mqtt/store/LocalSessionStore.java` | Session/Subscription 持久化 | ConcurrentHashMap 外层 entry 清理 |
| **订阅匹配** | `mqtt/subscribe/DefaultSubscriptionTreeMatcher.java` | Topic 树结构、共享订阅 | 改树结构会影响所有 match() 调用 |

---

## 5. 风险点（修改前必读）

### 🔴 P0 — 配额泄漏

**问题**：`ReceiveMaximumManager.acquire()` 执行后，所有退出路径必须有对应的 `release()`。

**泄漏位置清单**：

```
出站 release 位置（5 处，缺一不可）：
  1. PubAckCtrl — PUBACK 收到后
  2. PubCompCtrl — PUBCOMP 收到后
  3. write future 失败 — future listener 内
  4. channel inactive — write else 分支
  5. 消息过期 — alive() <= 0 分支

入站 release 位置（2 处）：
  1. Mqtt_3_4_message.handleQos1 — 每次处理末尾
  2. PubRelCtrl — PUBREL 收到后（existInboundMsg 前置拦截重发）
```

### 🔴 P0 — CAS 原子性

ReceiveMaximumManager 用 `AtomicInteger` + CAS 自旋。**禁止**写出两步非原子操作：

```java
// ❌ 错误
if (quota.intValue() == 0) return false;
return quota.decrementAndGet() >= 0;

// ✅ 正确
while (true) {
    int current = quota.get();
    if (current <= 0) return false;
    if (quota.compareAndSet(current, current - 1)) return true;
}
```

### 🔴 P0 — Ignite 分布式操作兜底

Ignite 缓存在集群关闭 / 节点离开期间访问会抛异常（`CacheInvalidStateException`、`IgniteInstanceNotActiveException` 等），必须就地捕获，不能让线程崩溃。

必须做：
1. `JmqttCluster.shutdown()` 用 `AtomicBoolean SHUTTING_DOWN` 守卫并发关闭
2. 所有 Ignite 缓存读写（`get/put/remove/query`）用 `try-catch Exception` 兜底
3. 关闭 ContinuousQuery 的 `QueryCursor` 必须在 `Ignite.close()` 之前

### 🔴 P0 — 订阅 ContinuousQuery 自触发循环与 stale 数据

`registerSubscriptionCacheListener()` 的 `ContinuousQuery` 回调**不写** subscriptionCache，只更新本地订阅树。remoteFilter 用 `selfBrokerId` 快照过滤本节点事件，避免自触发。

两个历史坑：
- **filter 不能用 `CLUSTER.cluster().localNode().id()`**：filter 在事件发生的远端节点执行，那样拿到的是远端自己的 id。必须序列化 `selfBrokerId` 快照比对 `Subscription.brokerId`。
- **订阅缓存不能放持久化区**：否则后启动节点从本地磁盘恢复 stale 分区，扫不到在线节点的真实订阅。用非持久化区 + `CacheRebalanceMode.SYNC` + 启动显式 `rebalance().get()`。
- **必须调 `subscriptionCache.query(q)` 注册查询**，否则 localListener 永远不触发。

### 🔴 P0 — 定时任务单一 owner 执行

`jmqtt-schedule-task` 是 REPLICATED 缓存，但**调度必须是单节点的**（`ScheduleTask.ownerBrokerId`）。历史 bug：存储分布式 + 每节点全量 reload 调度，导致一个遗嘱/延迟消息被 N 个节点各发一次。

红线：
- `create()` 必须绑定 `ownerBrokerId = 当前节点`；`reload()` 只调度 `owner==self`，其他节点任务跳过。
- 孤儿/宕机任务用 `cache.invoke` CAS 抢占 owner（多个存活节点竞争，只有一个成功）；**不能用 `replace(K,V,V)`**——ScheduleTask 没有 equals/hashCode，引用比较会失败。
- scheduleTaskCache 的 CQ localListener 内**只做本地内存操作**（`scheduleIfOwned`/`cancelLocal`），绝不写缓存，否则 UPDATED → listener → save → UPDATED 无限循环。
- `TimerUtil.start()` 必须**先 registerHandler 再 start()**，否则 reload 补执行的过期任务找不到 handler。
- DELAY_PUB 限流用集群 `IgniteAtomicLong`，释放用 `releaseDelayPubQuotaOnce(timerId)` 幂等（handler/create 失败/二次确认失败三路径只 decrement 一次）。

### 🟡 P1 — ConcurrentHashMap 外层 entry 泄漏

SessionStore 的缓存结构是 `Map<clientId, Map<msgId, Message>>`。内层 Map 会被清理，但外层 `clientId → 内层Map` 的 entry 如果不在 logout / session expiry 时 remove，会永久累积。

正确写法：`release*(clientId, null)` 时同时 `outerMap.remove(clientId)`。

### 🟡 P1 — cache 先于网络发送

QoS 过程消息的业务状态（cache、release）必须先于网络回执发送。回执发送失败不应该回滚业务状态——MQTT 协议本身靠客户端重发来保证一致性。

### 🟡 P1 — 集群 DTO 禁用 Java record

`ClusterMessageRecord` 等跨节点传输对象必须是普通 POJO（无参构造器 + 可写字段）。Ignite BinaryMarshaller 用反射 set 字段反序列化，Java `record` 的 final 字段会抛 `IllegalAccessException`，导致跨节点消息静默丢失。

### 🟢 P2 — 节点存储路径与 baseline

每个 Ignite 节点的持久化数据落在 `cluster.nodeDataPath/<currentNodeName>` 下。配置变更导致节点名变化会生成新的存储目录；`cleanStorageOnStart: true` 可清旧数据。集群激活后会手动把在线节点写入 baseline topology——若残留离线节点，PARTITIONED 缓存会抛 "all partition owners have left the grid"。

---

## 6. 关键数据结构

### 6.1 SessionStore 内部缓存（内存态）

```java
// QoS 1 出站：PUBLISH 已发出，等 PUBACK
Map<String, ConcurrentHashMap<Integer, Message>> sendCache;

// QoS 2 出站第二阶段：PUBREL 已发出，等 PUBCOMP
Map<String, ConcurrentHashMap<Integer, Object>> secTwoCache;

// QoS 2 入站：PUBREC 已发出，等 PUBREL
Map<String, ConcurrentHashMap<Integer, Message>> recCache;
```

### 6.2 ReceiveMaximumManager 配额结构

```java
// 每个 client 两个独立配额
Map<String, OutboundQuota> OUT_FLOW_MAP;  // 出站配额 + waitQueue
Map<String, Quota> IN_FLOW_MAP;           // 入站配额

// Quota 基类
class Quota {
    AtomicInteger quota;  // 剩余配额
    int receiveMaximum;   // 上限
}

// OutboundQuota 子类（额外持有 waitQueue + 时间轮驱动 consumer）
class OutboundQuota extends Quota {
    LinkedBlockingQueue<Message> waitQueue;
}
```

### 6.3 主题树节点结构

```java
class TreeNode {
    String token;                        // 当前层级 token，`+` / `#` / 具体字符串
    Map<String, TreeNode> children;      // 子节点
    Set<Subscription> subscriptions;     // 订阅到此节点的客户端
    boolean isWildcardPlus;              // 是否是 + 通配
    boolean isWildcardHash;              // 是否是 # 通配
}
```

---

## 7. 存储层

全部状态统一放 Ignite 分布式缓存（原生持久化），Store 类只做本地内存缓存 + IgniteCache 读写，无 MyBatis / H2：

| 缓存 | 模式 / region | 说明 | 何时读写 |
|------|--------------|------|---------|
| `jmqtt-session` | PARTITIONED / hot / backups=1 | SessionState 分布式真相源 | CONNECT / DISCONNECT / 查询 |
| `jmqtt-subscription` | PARTITIONED / warm / backups=1 + SYNC | 订阅关系（key=`clientId:topic`） | SUBSCRIBE / UNSUBSCRIBE / CONNECT 恢复 |
| `jmqtt-subscription-index` | PARTITIONED / warm / backups=1 + SYNC | 正向索引 key=clientId → Set\<topic\> | 订阅增删时双写 |
| `jmqtt-subscription-broker-index` | PARTITIONED / warm / backups=1 + SYNC | 反向索引 key=brokerId → Set\<clientId\> | 节点离开时 O(1) 清理 |
| `jmqtt-retain` | PARTITIONED / cold / backups=1 | 保留消息 | PUBLISH retain / SUBSCRIBE 推送 |
| `jmqtt-will` | PARTITIONED / cold / backups=1 | 遗嘱消息 | CONNECT 注册 / 异常离线触发 |
| `jmqtt-offline-msg` | PARTITIONED / cold / backups=1 | 离线消息 | PUBLISH 对方离线 / CONNECT 拉取 |
| `jmqtt-schedule-task` | PARTITIONED / cold / backups=1 / TRANSACTIONAL | 定时任务（owner 单节点执行，`ownerBrokerId`） | TimerUtil 创建/取消/重启恢复/owner 宕机 CAS 重分配 |
| `jmqtt-user` | PARTITIONED / warm / backups=1 + SYNC + QueryEntity SQL 索引（`JMQTT_USER`） | SCRAM 用户凭证 | 认证 / Web 用户管理（SQL 分页） |
| `jmqtt-global-broker-config` | REPLICATED / warm | 集群统一配置 | 启动时 seed / 监听变更 |

**Session 写入流程**（`LocalSessionStore.storeSession`）：
```
sessionCache.put(clientId, state)       // 本地内存 ConcurrentHashMap
JmqttCluster.putSession(clientId, state) // → sessionCache.put（Ignite PARTITIONED，backups=1，按主键写主分区与备份）
```

**getSession 查询优先级**：
```
本地 sessionCache → IgniteCache → NEVER_CONNECTED 默认值
（本地 miss 时查 Ignite，查到回填本地 cache）
```

**订阅跨节点同步**：写 `jmqtt-subscription` 触发 ContinuousQuery → 远端 localListener 比对 brokerId → 更新远端订阅树；后启动节点靠 `syncSubscriptionTreeFromCache()` 全量装载。

**序列化**：集群消息 DTO（`ClusterMessageRecord`、`Message`、`Subscription`、`SessionState`）依赖 Ignite BinaryMarshaller 反射，**不能用 Java `record`**（final 字段无法 set，会抛 `IllegalAccessException`），必须用普通 POJO + 无参构造器。DDL `sql/jmqtt_local.sql` 仅历史保留。

---

## 8. 与 AGENTS.md、README.md 的关系

| 文档 | 读者 | 内容侧重 |
|------|------|---------|
| README.md | 所有人 | 怎么启动、怎么构建、常见报错 |
| PROJECT.md | AI / 新成员（本文档） | 为什么这样设计、调用链怎么走、哪里不能碰 |
| AGENTS.md | AI / 协作者 | 禁止行为清单、编码红线、修改后检查清单 |
| specs/* | 所有人 | 详细规范（MQTT 消息处理、并发编程、Java 编码风格） |
