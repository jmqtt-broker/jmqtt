# JMQTT 架构设计文档

> 版本：v2.0 | 最后更新：2026-12-18

## 1. 系统定位

**JMQTT** 是一个去中心化分布式 MQTT Broker，采用 Java 21 + Netty + Apache Ignite 构建。

- **协议支持**：MQTT 3.1、MQTT 3.1.1、MQTT 5.0 三版本统一接入，按协议等级分流处理
- **传输层**：TCP / WebSocket / SSL-TCP / SSL-WebSocket / **QUIC**（RFC 9220，基于 Netty quiche，强制 TLS 1.3），五端口独立监听
- **集群模式**：基于 Apache Ignite 2.18，8 个分布式缓存统一承载会话/订阅/消息/用户/配置；订阅通过 ContinuousQuery 跨节点同步，跨节点消息通过 `ignite.message()` 广播/单播
- **持久化**：Ignite 原生持久化，按 hot / warm / cold 数据区分层；retain/will/offlineMsg 等需持久化的数据放 cold 区并配 backups=1，订阅等会话级瞬态数据放非持久化区
- **模块结构**：4 个子模块——`jmqtt-core`（Broker 主体，零 Spring）、`jmqtt-springboot-starter`（自动装配 + Web API）、`jmqtt-springboot-server`（Spring Boot 入口）、`jmqtt-test`（测试客户端）；双入口 `JmqttBroker.main()` / `JmqttApplication`

---

## 2. 整体架构图

```
┌─────────────────────────────────────────────────────────────────┐
│                         客户端层                                │
│      MQTTX / mosquitto_pub / 自定义 MQTT 客户端                  │
└──────────────────────────┬──────────────────────────────────────┘
                           │ TCP / WebSocket / SSL / QUIC(UDP)
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Netty 网络层                                │
│  ┌─────────┐  ┌─────────┐  ┌──────────┐  ┌──────────┐ ┌──────┐ │
│  │ TCP:1883│  │ WS :1884│  │SSL-TCP   │  │SSL-WS    │ │ QUIC │ │
│  └────┬────┘  └────┬────┘  └─────┬────┘  └─────┬────┘ └──┬───┘ │
│       └────────────┴─────────────┴─────────────┘         │      │
│                              │                           │      │
│                    NettyMqttHandler                      │      │
│                   (协议解码 → VirtualThread)               │      │
│                              │                           │      │
│       ┌──────────────────────┴───────────────────────────┘      │
│       │  QUIC 使用相同 Pipeline（QuicStreamChannel 是 Netty Channel）│
└──────────────────────────────┼──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                      协议处理层                                  │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │                    BaseCtrl 基类                          │    │
│  │    ctrlTable: Map<MqttMessageType, BaseCtrl>             │    │
│  └─────────────────────────┬───────────────────────────────┘    │
│                            │                                     │
│  ┌─────────────────────────┼───────────────────────────────┐    │
│  │                         │                               │    │
│  ▼                         ▼                               ▼    │
│ ConnectCtrl             PublishCtrl                    SubscribeCtrl  ...
│ (CONNECT)               (PUBLISH)                     (SUBSCRIBE)      │
│                            │                                     │
│              ┌─────────────┴──────────────┐                     │
│              │                             │                      │
│     MQTT 3.1/3.1.1                  MQTT 5.0                      │
│     Mqtt_3_4_xxx                   Mqtt_5_xxx                    │
│     (版本差异化处理)               (extends Mqtt_3_4_xxx)          │
└──────────────────────────────┬──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                      消息分发层                                  │
│                                                                  │
│                  MessageDispatcher                               │
│          LinkedBlockingQueue + VirtualThread                     │
│                                                                  │
│          ┌───── DispatcherTask (批量出队) ──────┐                │
│          │                                      │                │
│          ▼                                      ▼                │
│  ┌───────────────┐                  ┌───────────────┐           │
│  │ 订阅匹配       │                  │ ReceiveMaximum │           │
│  │ (主题树)       │                  │ (MQTT 5 配额)  │           │
│  └───────┬───────┘                  └───────┬───────┘           │
│          │                                  │                    │
│          └──────────────┬───────────────────┘                    │
│                         ▼                                        │
│               write() → Netty Channel                            │
└──────────────────────────────┬──────────────────────────────────┘
                               │
           ┌───────────────────┼───────────────────┐
           ▼                   ▼                   ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│   在线客户端      │ │    离线消息      │ │   集群转发          │
│  直接发送         │ │  Ignite 缓存     │ │  Ignite messaging │
└──────────────────┘ └──────────────────┘ └────────────────────┘
```

---

## 3. 模块职责

### 3.1 模块依赖关系

```
jmqtt/ (4 个子模块)
├── jmqtt-core/              ← Broker 主体（零 Spring）
│   ├── cluster/             ← Ignite 集群（8 缓存 + ContinuousQuery + messaging）
│   │   ├── JmqttCluster / ClusterConfig / ClusterMessageDispatcher
│   │   ├── ClusterUserStore     ← SCRAM 用户缓存
│   │   ├── Slf4jIgniteLogger    ← Ignite 日志桥接
│   │   └── handler/             ← 集群消息处理器
│   ├── common/              ← 通用常量、线程工厂、CacheHelper
│   ├── config/              ← YAML 配置加载 + ConfigSync
│   ├── exception/           ← 自定义异常
│   ├── netty/               ← 网络层 (TCP/WS/SSL/QUIC)
│   │   ├── NettyServer / QuicServer
│   │   ├── session/         ← ClientSession, ClientManager
│   │   ├── coder/           ← WebSocket 编解码
│   │   ├── config/          ← NettyConfig, TLS
│   │   ├── event/           ← ChannelEvent 事件模型
│   │   └── helper/          ← ChannelUtil, ChannelHelper
│   └── mqtt/                ← ⭐ 核心协议层
│       ├── auth/            ← JmqttAuth 接口 + SCRAM 子模块（scram/）
│       ├── config/          ← BrokerConfig
│       ├── control/         ← 报文处理 Ctrl 组 + handler + dispatcher
│       ├── helper/          ← Reason, MessageUtil, ReceiveMaximumManager, TopicAliasManager
│       ├── model/           ← Message, Subscription, SubscriptionOption
│       ├── store/           ← 存储层（SessionStore / MessageStore，基于 IgniteCache）
│       ├── subscribe/       ← 主题树匹配
│       └── timer/           ← 定时调度（Netty 时间轮）
├── jmqtt-springboot-starter/ ← 自动装配 + Web 管理端 API
├── jmqtt-springboot-server/  ← Spring Boot 启动入口（JmqttApplication）
└── jmqtt-test/               ← 测试客户端（SCRAM / QUIC 演示）
```

**依赖方向**：`netty → mqtt ← cluster`，三层通过 `JmqttContext` 静态上下文桥接；starter / server 依赖 core。

### 3.2 核心类职责表

| 类 | 职责 | 生命周期 |
|----|------|----------|
| `JmqttBroker` | 总启动器，持有所有组件引用 | 单例（main 启动，shutdown 关闭） |
| `JmqttContext` | 静态上下文门面，持有 broker/config/store/dispatcher 等全局引用 | 单例（与 Broker 同生命周期） |
| `NettyServer` | 五端口 Netty 服务启动（TCP/WS/SSL-TCP/SSL-WS/QUIC） | 单例 |
| `QuicServer` | QUIC 传输层独立服务器（UDP DatagramChannel + quiche） | 单例（NettyServer 内部持有） |
| `BaseCtrl` | MQTT 报文处理基类，按版本分发 handler | 11 个实例（每种报文类型一个，含 AuthCtrl） |
| `MessageDispatcher` | 异步批量消息分发器 | 单例 |
| `ReceiveMaximumManager` | MQTT 5 出站/入站配额管理 | 静态方法调用，内部按 clientId 维护 Quota |
| `DefaultSubscriptionTreeMatcher` | 主题树订阅匹配 | 单例 |
| `LocalSessionStore` | 会话/订阅/QoS 消息缓存（本地 ConcurrentHashMap + IgniteCache） | 单例 |
| `LocalMessageStore` | 遗嘱/保留消息（直接读写 IgniteCache） | 单例 |
| `ScheduleTaskScheduler` | 定时任务调度器（HashedWheelTimer + Ignite `jmqtt-schedule-task` 缓存） | 单例 |
| `TopicAliasManager` | TopicAlias 双向映射（上行 Client→Broker + 下行 Broker→Client，各自独立 Map + 轮询分配） | 静态工具类 |
| `JmqttCluster` | Ignite 集群管理（启停、8 缓存、ContinuousQuery、baseline、节点离开清理） | 静态工具类 |
| `ClusterMessageDispatcher` | 集群消息收发（`ignite.message()` 广播/单播） | 单例 |
| `ClusterUserStore` | SCRAM 用户凭证缓存（`jmqtt-user`） | 静态工具类 |
| `ConfigSync` | 集群统一配置（`jmqtt-global-broker-config`） | 静态工具类 |
| `PublishMessageHandler` | 集群跨节点 PUBLISH 处理器 | 单例（Dispatcher 注册） |

---

## 4. 启动流程

```
main()  [JmqttBroker.main() 或 Spring Boot JmqttApplication]
  │
  ▼
JmqttBroker.start() → new JmqttBroker(config) → broker.startup()
  │
  ├── 构造期：
  │   ├── 加载 jmqtt.yml → JmqttConfig (broker + netty + cluster)
  │   ├── DefaultSubscriptionTreeMatcher ← 空树
  │   ├── LocalSessionStore / LocalMessageStore ← 内存缓存初始化
  │   ├── DefaultJmqttAuth ← 用户名密码认证 + SCRAM-SHA-1/256/512（见 §17）
  │   ├── MessageDispatcher ← LinkedBlockingQueue + VirtualThread Executor
  │   ├── 注册 11 个 Ctrl → JmqttContext.registerCtrl(MqttMessageType, ctrl)
  │   └── NettyServer ← 持网络配置
  │
  └── startup()：
      ├── 1. JmqttCluster.start() → Ignition.start(cfg)（Ignite 嵌入式节点）
      │      ├── TcpDiscoverySpi（发现端口 port）+ TcpCommunicationSpi（通信端口 communicationPort）
      │      ├── DataStorageConfiguration（hot/warm/cold/volatile_ region）
      │      ├── 激活集群 + 手动 setBaselineTopology(在线节点)
      │      ├── ClusterUserStore.init() → jmqtt-user
      │      ├── getOrCreateCache × 8（session/subscription/索引×2/retain/will/offlineMsg/scheduleTask）
      │      ├── syncSubscriptionTreeFromCache() → 全量装载订阅树
      │      ├── registerSubscriptionCacheListener() → ContinuousQuery
      │      └── ClusterMessageDispatcher.start() → ignite.message() 收发
      ├── 2. jmqttAuth.onClusterReady() → seed 默认用户
      ├── 3. ConfigSync.syncGlobalConfig() → 集群统一配置
      ├── 4. MessageDispatcher.start()
      ├── 5. TimerUtil.start() → ScheduleTaskScheduler.start()
      └── 6. NettyServer.start() → TCP(1883) / WS(1884) / SSL(8883) / SSL-WS(8884) / QUIC(14567, 可选)
```

---

## 5. 消息处理链路

### 5.1 入站（客户端 → Broker）

```
Netty TCP/WS Pipeline
  │
  ▼
MqttDecoder → MqttMessage
  │
  ▼
NettyMqttHandler.channelRead(ctx, msg)
  │
  └── Thread.startVirtualThread(() -> process(ctx, msg))
        │
        ▼
      JmqttContext.getCtrl(msg.fixedHeader().messageType())
        │
        ▼
      BaseCtrl.processCtrl(ctx, msg)
        │
        ├── MqttVersion.protocolLevel() == 5 → Mqtt_5_xxx
        └── MqttVersion.protocolLevel() != 5 → Mqtt_3_4_xxx
        │
        ▼
      版本差异化处理（CONNECT 链式校验 / PUBLISH QoS 处理 / SUBSCRIBE 等）
        │
        ▼
      MessageDispatcher.accept(subscription, message)
```

### 5.2 出站（Broker → 客户端）

```
MessageDispatcher.DispatcherTask.run()
  │
  ├── 1. 批量从 messageQueue 取消息
  │
  ├── 2. SubscriptionMatcher.match(topic) → List<Subscription>
  │
  ├── 3. 对每个 subscription:
  │      ├── 计算 minQos = min(publisherQos, subscriberMaxQos)
  │      ├── MQTT 5: ReceiveMaximumManager.acquireOutbound()
  │      ├── QoS > 0: cacheOutboundMsg (sendCache)
  │      ├── message.copy() → 设置 QOS/msgId
  │      └── write(clientSession.channel, message)
  │
  └── 4. write 异常处理:
         ├── future 失败 → releaseOutbound + 可选 storeOffline
         └── channel inactive → releaseOutbound + storeOffline
```

### 5.3 QoS 2 状态机

**入站（Broker 收）**：
```
客户端 PUBLISH(DUP=0)
  → acquireInbound ✓
  → cacheInboundMsg (recCache)
  → 发 PUBREC

客户端 PUBLISH(DUP=1) 重发
  → existInboundMsg(recCache) = true
  → 只回 PUBREC，不重新 acquire

客户端 PUBREL
  → releaseInboundMsg (recCache.remove)
  → dispatcherMessage (下游投递)
  → releaseInbound
  → 发 PUBCOMP
```

**出站（Broker 发）**：
```
Broker PUBLISH(QoS=2)
  → acquireOutbound ✓
  → cacheOutboundMsg (sendCache)
  → 发 PUBLISH

客户端 PUBREC
  → releaseOutboundMsg (sendCache.remove)
  → cacheOutboundSecMsgId (secTwoCache)
  → 发 PUBREL

客户端 PUBCOMP
  → releaseOutboundSecMsgId (secTwoCache.remove)
  → releaseOutbound
```

---

## 6. ReceiveMaximum 配额管理（MQTT 5）

### 6.1 设计概述

MQTT 5.0 Receive Maximum 是**双向独立**的：
- **客户端 CONNECT Receive Maximum** → 服务端出站配额上限（服务端同时向该客户端发送 QoS > 0 消息数）
- **服务端 CONNACK Receive Maximum** → 服务端入站配额上限（服务端同时接受该客户端 QoS > 0 消息数）

### 6.2 类结构

```java
Quota (基类，纯 CAS 计数器)
├── clientId
├── receiveMaximum (配额上限)
├── quota (AtomicInteger)
├── acquire()    // CAS 自旋原子递减
├── release()    // CAS 自旋原子递增到上限
└── destroy()    // 空实现

OutboundQuota extends Quota (出站专属)
├── waitQueue (LinkedBlockingQueue<QuotaMsg>, 容量 1024)
├── waiting (AtomicBoolean, consumer 运行标志)
├── acquire(QuotaMsg)  // 失败时入等待队列
├── consumer()         // 时间轮驱动，waitQueue → send()
└── release()          // super.release() 后触发 consumer

ReceiveMaximumManager (静态入口)
├── OUT_FLOW_MAP: Map<String, OutboundQuota>
├── IN_FLOW_MAP: Map<String, Quota>
├── createOutbound(clientId, receiveMaximum)
├── destroyOutbound(clientId)
├── acquireOutbound(clientId)        // 无参，纯获取配额
├── acquireOutbound(clientId, sub, msg)  // 带消息，失败入队
├── releaseOutbound(clientId)
├── createInbound(clientId, receiveMaximum)
├── destroyInbound(clientId)
├── acquireInbound(clientId)
└── releaseInbound(clientId)
```

### 6.3 核心调用点

| 方向 | acquire 位置 | release 位置 |
|------|-------------|-------------|
| 出站 | `MessageDispatcher.send()` 内，`qos > 0 && mqtt5` 时 | `PubAckCtrl` / `PubCompCtrl` / write future / channel inactive / 消息过期 |
| 入站 | `Mqtt_5_message.handleQos1/2` 内，existInboundMsg 检查之后 | `handleQos1` 末尾 / `PubRelCtrl`（QoS 2） |

### 6.4 CAS 原子性保证

```java
// acquire: get + compareAndSet 自旋
while (true) {
    int current = quota.get();
    if (current <= 0) return false;
    if (quota.compareAndSet(current, current - 1)) return true;
}

// release: get + compareAndSet 自旋 + 上限守卫
while (true) {
    int current = quota.get();
    if (current >= receiveMaximum) return;
    if (quota.compareAndSet(current, current + 1)) break;
}
```

---

## 7. 定时调度模块（timer）

### 7.1 设计

- **底层**：Netty `HashedWheelTimer`（tick=150ms, wheelSize=512，线程用 Virtual Thread）
- **持久化**：Ignite 缓存 `jmqtt-schedule-task`（PARTITIONED / cold / backups=1 / TRANSACTIONAL），由 `LocalDBScheduleTaskStorage` 读写，key=timerId
- **单一 owner 执行**（集群核心）：`ScheduleTask.ownerBrokerId` 标记唯一执行节点（=创建节点 consistentId）。
  - `create()` 绑定 owner 为本节点，本地注册时间轮；
  - `reload()` 只调度 `owner==self` 的任务，孤儿任务（owner 为空或已离线）用 `cache.invoke` CAS 抢占，只有一个节点抢到；
  - owner 宕机时（`EVT_NODE_LEFT/FAILED`）`JmqttCluster.reassignTasksOfNode()` 把该节点任务 CAS 抢占到存活节点，改 owner 触发 UPDATED 事件，由 scheduleTaskCache 的 ContinuousQuery 驱动新 owner 接管（`scheduleIfOwned()`）；
  - `cancel()` 先删缓存，CQ 的 REMOVED 事件让所有节点清本地 Timeout，实现跨节点取消。
- **过期补执行**：reload 时对过期任务一律 `dispatchTask`（不再因 exec!=1 丢弃），保证遗嘱/延迟消息/会话清理不丢。
- **幂等去重**：`dispatching` Set 防同一 timerId 并发重复执行；timerTask 到点二次确认 owner 仍是本节点，防网络分区假死窗口重复执行。
- **同步写入**：`create()` 直接 `storage.save()` 写 Ignite 缓存 + 注册时间轮，无异步 flush 线程

### 7.2 API

```java
// 创建一次性延迟任务（5 秒后执行）
TimerUtil.add("session:expire:client123", TimerType.SESSION, 5, "client123");

// 创建周期任务（每 60 秒）
TimerUtil.addCycle("broker:health", TimerType.HEALTH_CHECK, 60, null);

// 取消 / 重调度
TimerUtil.cancel("session:expire:client123");
TimerUtil.reschedule("session:expire:client123", 3600);
TimerUtil.exists("session:expire:client123");
```

### 7.3 TimerType 枚举

| 类型 | 业务场景 | 处理流程 |
|------|----------|----------|
| SESSION | 会话过期（MQTT 5 Session Expiry Interval） | timerId 触发时调用 `SessionStore.clearSession()` |
| WILL | 遗嘱消息延迟发送（Will Delay Interval） | timerId 触发时发布遗嘱消息 |
| **DELAY_PUB** | **延迟发布**（`$delayed/{sec}/{realTopic}`） | JSON 序列化完整 Message → 触发时反序列化 → `MessageDispatcher` 正常分发 |
| HEALTH_CHECK | Broker 健康检查（周期） | 自注册 + 周期性打日志 |

### 7.4 ScheduleTaskScheduler 核心流程

- `create()` → 构造 ScheduleTask（绑定 `ownerBrokerId=当前节点`）→ `storage.save(task)` → `schedule()` 注册时间轮。
- `reload()` → 遍历 `storage.loadAll()`：owner==self 才 `scheduleFromStorage()`；孤儿任务 CAS 抢占；其他节点任务跳过。
- `scheduleFromStorage()` → 过期任务 `dispatchTask` 补执行（非周期则删除缓存），未过期则 `schedule()`。
- `cancel()` → 先 `storage.remove()`（CQ REMOVED 通知所有节点清本地 Timeout）→ `cancelLocal()`；`reschedule()` → 更新 expireAt + 重新注册。
- `scheduleIfOwned()` → CQ UPDATED 事件入口，仅 owner==self 且未调度时注册。
- `schedule()` 幂等：注册前先取消同 timerId 旧 Timeout，避免 create 与 CQ 重复注册。
- 周期任务触发后更新 `expireAt` 并重新 schedule；一次性任务执行后从缓存删除。
- 所有任务存在 `Map<String, Timeout> timeouts` 中，`stop()` 时 `wheelTimer.stop()` + 清空。
- `dispatchTask()` 按 `TimerType` 查 `TaskHandler` 分发：`dispatching` Set 去重 + try-catch 保证时间轮线程不崩。

### 7.5 延迟发布（`$delay`）

#### 7.5.1 Topic 格式

```
$delayed/{DelayInterval}/{RealTopicPath}
```

- `DelayInterval`：正整数秒，解析失败 → 直接丢弃消息
- `RealTopicPath`：真实主题路径，可为多级（`$delayed/60/order/pay/123` → 60s 后向 `order/pay/123` 发布）
- Topic 前缀定义：`JmqttConst.DELAY_IDENTIFIERS = "$delay"`，解析时拼接为 `"$delayed/"`

#### 7.5.2 BrokerConfig 配置项

| 配置 | 默认值 | 说明 |
|------|--------|------|
| `enableDelayPub` | `true` | 延迟发布总开关，关闭后 `$delayed/*` 作为普通 topic 正常分发 |
| `maxDelayPubConcurrency` | `65535` | 集群最大并发延迟消息数，超过直接丢弃 |

#### 7.5.3 并发控制

计数器由 JVM 静态 `AtomicInteger` 改为 **Ignite 集群级 `IgniteAtomicLong`**（`jmqtt-delay-pub-count`），集群总并发 = max，不再是每节点 max。集群未启动时降级到本地 `AtomicInteger`。

```
CAS 双检查模式（集群计数）：
① getDelayPubCount() 粗筛 ≥ max → 丢弃
② acquireDelayPubQuota() 原子获取
   - 成功 < max → 创建任务（owner 节点 DELAY_PUB handler 执行时释放）
   - 成功 ≥ max → 回滚 + 丢弃
释放：releaseDelayPubQuotaOnce(timerId) 幂等（QUOTA_RELEASED + 1h TTL 清理），
      handler 执行 / create 失败 / 二次确认失败三条路径只 decrement 一次。
```

#### 7.5.4 QoS 回复流程

延迟消息**不走入口拦截**，而是在 **QoS 回复完成后**才判断延迟：

```
QoS 0: PUBLISH → handlePostAck → 判断延迟
QoS 1: PUBLISH → PUBACK → handlePostAck → 判断延迟
QoS 2: PUBLISH → cache + PUBREC → PUBREL → PUBCOMP → handlePostAck → 判断延迟
```

这样无论客户端发什么 QoS 的延迟消息，都能拿到完整协议回复，Broker 在回复确认后才决定创建定时器还是直接分发。

### 7.6 ScheduleTask 结构（Ignite 缓存 value）

```java
class ScheduleTask {
    String timerId;         // key，唯一标识
    String type;            // TimerType.name()
    Long   expireAt;        // 过期时间戳（秒）
    Long   expire;          // 过期间隔（秒），周期任务用
    String data;            // 业务数据（JSON 或纯字符串）
    Integer cycle;          // 0=一次性, 1=周期
    Integer exec;           // 历史遗留字段，现不再作为过期任务判据（保留兼容旧数据）
    String ownerBrokerId;   // 唯一执行节点（consistentId），create 绑定、failover CAS 抢占
}
```

存放于 Ignite 缓存 `jmqtt-schedule-task`（PARTITIONED / cold / backups=1 / TRANSACTIONAL），集群内所有节点共享。必须保持 POJO（不能用 record），否则 Ignite BinaryMarshaller 无法反序列化 final 字段。历史 DDL `sql/jmqtt_local.sql` 中的 `schedule_task` 表仅作参考，运行时不再使用。

---

## 8. 集群模块

### 8.1 架构

JMQTT 集群基于 Apache Ignite 2.18 嵌入式节点实现。每个 Broker 进程即一个 Ignite Server 节点，集群状态完全由分布式缓存承载：

```
┌───────────────────────────┐                    ┌───────────────────────────┐
│        Node A (Broker)     │                    │        Node B (Broker)     │
│  ┌─────────────────────┐  │   ignite.message()  │  ┌─────────────────────┐  │
│  │ ClusterMessage      │  │  ◄──────────────────►│  │ ClusterMessage      │  │
│  │ Dispatcher          │  │  broadcast / unicast │  │ Dispatcher          │  │
│  │ (VT Executor)       │  │                     │  │ (VT Executor)       │  │
│  └──────────┬──────────┘  │                     │  └──────────┬──────────┘  │
│             │             │                     │             │             │
│  ┌──────────┴──────────┐  │                     │  ┌──────────┴──────────┐  │
│  │ PublishMessage      │  │                     │  │ PublishMessage      │  │
│  │ Handler             │  │                     │  │ Handler             │  │
│  └─────────────────────┘  │                     │  └─────────────────────┘  │
│                           │                     │                           │
│  ┌───────────────────────────────────────┐     │  ┌───────────────────────────────────────┐
│  │        IgniteCache（8+ 张）             │◄────┼──┤        IgniteCache（8+ 张）             │
│  │  jmqtt-session          PARTITIONED    │     │  │  jmqtt-session          PARTITIONED    │
│  │  jmqtt-subscription     PARTITIONED    │     │  │  jmqtt-subscription     PARTITIONED    │
│  │  jmqtt-subscription-index             │     │  │  jmqtt-subscription-index             │
│  │  jmqtt-subscription-broker-index      │     │  │  jmqtt-subscription-broker-index      │
│  │  jmqtt-retain / will / offline-msg    │     │  │  jmqtt-retain / will / offline-msg    │
│  │  jmqtt-schedule-task / user / config  │     │  │  jmqtt-schedule-task / user / config  │
│  └───────────────────────────────────────┘     │  └───────────────────────────────────────┘
│             │ 原生持久化（jmqtt-cold 区）         │             │ 原生持久化（jmqtt-cold 区）
└───────────────────────────────────────────────┘  └───────────────────────────────────────────────┘
```

**三条同步路径**：
1. **会话**：`sessionCache`（PARTITIONED + backups=1）按 clientId 主键路由到主分区节点，备份 1 份；`ScanQuery` 跨分区遍历全量供控制台列表/节点离开清理使用。
2. **订阅**：写 `subscriptionCache` 触发 ContinuousQuery → 远端 localListener 更新本地订阅树；后启动节点启动时全量装载。
3. **跨节点消息**：`ignite.message()` 在 topic 上广播/单播 `ClusterMessage`，目标节点 handler 分发。

发现与通信各占一个端口：Discovery（`cluster.port`）+ Communication（`cluster.communicationPort`，默认 port+1）。节点通过 Discovery 端口加入集群后交换通信端口。

### 8.2 消息类型（ClusterMessage.EventType）

当前只有一个事件类型：

| 类型 | 数据 DTO | 说明 |
|------|----------|------|
| `MESSAGE_DISPATCH` | `ClusterMessageRecord`（message + subscription + retain） | 跨节点 PUBLISH 消息分发：消息发布节点把消息单播给订阅所在节点 |

`ClusterMessage<T>` 封装 `eventType` + `brokerId`（发送节点）+ `payload`。`EventType` 历史上曾定义 SUBSCRIBE / UNSUBSCRIBE / SESSION_CONNECT / SESSION_DISCONNECT / RETAIN 等，现已全部移除——订阅/会话由缓存同步接管，retain/will 直接写 Ignite 缓存。

### 8.3 Handler 注册表

`ClusterMessageDispatcher.registerHandler()` 只注册 **1 个** handler：

- `PublishMessageHandler`（`MESSAGE_DISPATCH`）：收到跨节点消息后，调用 `MessageDispatcher` 按订阅分发到本地客户端。

`handleMessage()` 过滤 `brokerId == localBrokerId`（自己的消息不处理），再交给 VT Executor 异步执行。

### 8.4 ClusterMessageDispatcher 收发

```java
// 广播给所有远端节点（forRemotes）
public void broadcast(ClusterMessage<?> message) {
    ignite.message(ignite.cluster().forRemotes())
          .send(JmqttCluster.BROADCAST_TOPIC, message);
}

// 只广播给 keeper 角色节点
public void broadcastToKeeper(ClusterMessage<?> message) {
    ignite.message(ignite.cluster().forPredicate(n ->
        "keeper".equals(n.attribute("jmqtt.role"))))
          .send(JmqttCluster.KEEPER_BROADCAST_TOPIC, message);
}

// 单播给指定节点（按 consistentId 选，不用易变的 node id）
public boolean unicast(ClusterNode target, ClusterMessage<?> message) {
    ClusterGroup group = ignite.cluster().forPredicate(
        n -> Objects.equals(target.consistentId(), n.consistentId()));
    if (group.nodes().isEmpty()) return false;   // 拓扑未收敛
    ignite.message(group).send(JmqttCluster.BROADCAST_TOPIC, message);
    return true;
}
```

**接收**：两个 topic 各注册 `localListen`，收到 `ClusterMessage` 后过滤自身 brokerId、查 handler、VT 异步执行。

**unicast 重试**：`JmqttCluster.unicast()` 首次发送失败时重新读当前拓扑再发一次——常见失败原因是目标节点正在重启 / 拓扑视图未收敛，刷新后通常恢复。

### 8.5 订阅跨节点同步（ContinuousQuery）

#### 8.5.1 启动装载 + 变更监听

`JmqttCluster.start()` 顺序执行两步，缺一不可：

```
syncSubscriptionTreeFromCache()          // 后加入节点全量装载
  ├─ CLUSTER.cache("jmqtt-subscription").rebalance().get()  // 显式等 rebalance 完成
  └─ subscriptionCache.query(new ScanQuery<>()) → matcher.subscribe(每条)

registerSubscriptionCacheListener()     // 增量变更监听
  └─ subscriptionCache.query(continuousQuery) → subQueryCursor（必须持有引用）
```

#### 8.5.2 ContinuousQuery 三个关键点

```java
ContinuousQuery<String, Subscription> q = new ContinuousQuery<>();

// ① remoteFilter 必须用 brokerId 快照：filter 在事件发生的节点执行，
//    调 localNode().id() 拿到的是远端自己的 id，无法排除自身事件。
final String selfBrokerId = localBrokerId;
q.setRemoteFilter((CacheEntryEventSerializableFilter<String, Subscription>) event -> {
    Subscription s = event.getValue() != null ? event.getValue() : event.getOldValue();
    return s == null || selfBrokerId == null || !selfBrokerId.equals(s.getBrokerId());
});

// ② localListener 只更新本地订阅树，绝不写 subscriptionCache（避免自触发循环）
q.setLocalListener(events -> { /* CREATED/UPDATED → matcher.subscribe；REMOVED → matcher.unSubscribe */ });

// ③ 必须调用 query() 注册，并持有 cursor 引用；否则 listener 永不触发 / 被 GC 释放
subQueryCursor = subscriptionCache.query(q);
```

**去重**：`subEventDedup` 按 key 做 1 秒窗口去重，避免同一订阅短时间内重复事件。

#### 8.5.3 订阅缓存配置

| 缓存 | 模式 | region | rebalance |
|------|------|--------|-----------|
| `jmqtt-subscription` | PARTITIONED / backups=1 | jmqtt-warm | SYNC |
| `jmqtt-subscription-index` | PARTITIONED / backups=1 | jmqtt-warm | SYNC |
| `jmqtt-subscription-broker-index` | PARTITIONED / backups=1 | jmqtt-warm | SYNC |

> 历史踩坑：早期 REPLICATED + 持久化区时，后启动节点优先从本地磁盘恢复 stale 分区，导致扫不到在线订阅。改为 PARTITIONED + backups=1 后，订阅树装载走 `ScanQuery` 跨分区遍历全量，CQ 为集群级订阅且 `remoteFilter` 用序列化 brokerId 快照过滤，均不依赖本地全量副本；保留 SYNC rebalance 让本节点负责的分区在启动期就位。切换缓存模式需清理旧持久化数据目录。

三张缓存的关系：
- `jmqtt-subscription`：key=`clientId:topic`，value=Subscription（主数据）
- `jmqtt-subscription-index`：key=clientId，value=Set\<topic\>（正向索引，O(1) 查某客户端全部订阅）
- `jmqtt-subscription-broker-index`：key=brokerId，value=Set\<clientId\>（反向索引，节点离开时 O(1) 清理）

### 8.6 节点加入/离开

**加入**：Ignite DiscoveryEvent（`EVT_NODE_JOINED`）→ `memberMap` 记录节点。

**离开/失败**：`EVT_NODE_LEFT` / `EVT_NODE_FAILED` → 清理该节点的所有会话和订阅：
```
cleanupSessionsOfNode(brokerId):
    sessionCache.query(ScanQuery(brokerId 过滤)) → 逐个 remove

cleanupSubscriptionsOfNode(brokerId):
    subscriptionBrokerIndexCache.getAndRemove(brokerId) → clientIds
    for clientId: subscriptionIndexCache.getAndRemove(clientId) → topics
    for topic: subscriptionCache.remove("clientId:topic")

reassignTasksOfNode(brokerId):
    scheduleTaskCache.query(ScanQuery(owner==brokerId)) → 该节点名下全部任务
    for task: cache.invoke(CAS 改 owner 为本节点) → 只有一个存活节点抢到
    改 owner 触发 UPDATED → scheduleTaskCache 的 CQ → 新 owner.scheduleIfOwned()
```

`findNode(brokerId)` 每次从当前拓扑 `CLUSTER.cluster().nodes()` 按 `consistentId` 实时匹配，不用 `memberMap` 缓存——避免启停/事件乱序时拿到已失效的旧节点对象。

**定时任务集群化**：`jmqtt-schedule-task` 是 PARTITIONED + backups=1 缓存，且**只有一个 owner 节点执行**（`ownerBrokerId`），避免原"存储分布式、调度本地"导致的 N 节点重复执行，也避免 REPLICATED 让 data 中的完整 Message JSON 随节点数线性膨胀。关键机制：
- `reload()` 只调度 owner==self 的任务；孤儿任务（owner 为空/离线）CAS 抢占。
- scheduleTaskCache 注册 ContinuousQuery：CREATED/UPDATED 且 owner==self → `scheduleIfOwned`；REMOVED → 所有节点 `cancelLocal`（跨节点取消）。CQ localListener 内只做本地内存操作，不写缓存（防循环触发）。
- owner 宕机的任务重分配见上文 `reassignTasksOfNode()`。
- 已验证（本地单节点实测）：`cache.invoke` 的 8 线程 CAS 竞争只有 1 个成功；`IgniteAtomicLong` 集群计数正确；新增 owner 字段的 POJO 序列化往返正常。

### 8.7 baseline topology 与持久化

开启 Ignite 原生持久化后，只有 baseline 内的节点持有分区。`JmqttCluster.createIgnite()` 在集群激活后：

```
currentBaseline = CLUSTER.cluster().currentBaselineTopology()
onlineNodes    = CLUSTER.cluster().nodes()
if (baselineIds != onlineIds) CLUSTER.cluster().setBaselineTopology(onlineNodes)
```

- 手动 setBaselineTopology 与 auto-adjust 互斥，**不能同时开启**（否则 `BaselineAdjustForbiddenException`）。
- 清理 baseline 中残留的离线节点，避免 PARTITIONED 缓存访问抛 `all partition owners have left the grid`。
- `retain` / `will` / `offlineMsg` 等 PARTITIONED 缓存配 `backups=1`。
- 数据区在 `BrokerConfig.ignite` 配置：hot（非持久化）/ warm / cold（持久化）/ volatile_；通过 `DataRegionConfiguration` 注入。

### 8.8 序列化红线

集群内传输的 DTO（`ClusterMessage`、`ClusterMessageRecord`、`Message`、`Subscription`、`SessionState`、`ScheduleTask`）依赖 Ignite BinaryMarshaller 反射读写字段：

- ❌ **禁止用 Java `record`**：final 字段无法被反射 set，抛 `IllegalAccessException`，跨节点消息静默丢失。`ClusterMessageRecord` 曾有此问题，已改回普通 POJO（`@Getter @Setter @NoArgsConstructor @AllArgsConstructor`）。
- ✅ 用普通 POJO + 无参构造器 + 可写字段。
- `ClusterMessage<T>` 显式 `implements Serializable`。

### 8.9 统一配置（ConfigSync）

`ConfigSync.syncGlobalConfig()` 在集群启动后执行：

- 缓存 `jmqtt-global-broker-config`（REPLICATED / cold）为空时，把本地 `JmqttConfig` 展平（flatten）后 seed 进去；`flatten()` **按声明类型**（`JmqttConfig.class` 及字段声明类型）反射字段，不按运行时 `obj.getClass()`，避免 Spring `@Configuration` 的 CGLIB 代理类（`StarterConfig$$SpringCGLIB$$0`）合成字段 `$$beanFactory` / `CGLIB$CALLBACK_*` 把 Spring 内部对象图带进递归；同时增加 `IdentityHashMap` 路径环检测、16 层深度上限，并把 `Class`/`ClassLoader`/`java.lang.reflect.*`/`java.nio.*`/`org.springframework.*` 视为叶子值，防止 StackOverflowError；
- 非空时 `applyCacheToConfig()` 反向覆盖本地配置，保证全集群配置一致；
- 注册 ContinuousQuery + Ignite Messaging（`jmqtt-global-config-changes`）双通道监听配置变更，实时下发到各节点；`refreshLocalConfig()` 在控制台读取前对齐集群真相源。

标记 `@LocalConfig` 的类或字段（如 `ClusterConfig` 全类、`NettyConfig` 中的端口/启用开关/Epoll/监听队列/QUIC 传输参数/TLS）不参与全局同步，保持节点本地独立。`NettyConfig` 的 5 个 TCP 连接级选项（`noDelay`、`soKeepAlive`、`tcpSndBuf`、`tcpRcvBuf`、`pooledByteBufAllocatorEnable`）走全局同步，由 `NettyServer` 在 `ChannelInitializer.initChannel` 动态读取，**仅对新建立的连接生效**。

---

## 9. 存储架构

### 9.1 存储分层

当前版本所有集群状态统一存 Ignite 缓存，Store 层只做本地内存缓存 + IgniteCache 读写，无 MyBatis-Plus / H2 / 异步 flush 线程：

```
请求路径: Client → Netty → Ctrl → Store
                                  │
                    ┌─────────────┴──────────────┐
                    ▼                            ▼
             LocalSessionStore             LocalMessageStore
                    │                            │
         本地 ConcurrentHashMap              (无本地缓存)
                    │                            │
                    └─────────────┬──────────────┘
                                  ▼
                    ┌─────────────────────────┐
                    │  IgniteCache（分布式）     │
                    │  REPLICATED / PARTITIONED │
                    │  + 原生持久化（cold 区）   │
                    └─────────────────────────┘
                                  │
                    ContinuousQuery / rebalance
                                  ▼
                         跨节点自动同步
```

**getSession 查询优先级**：本地 `sessionCache` → Ignite `jmqtt-session` → `NEVER_CONNECTED` 默认值（查到后回填本地 cache）。

**写入流程**：`LocalSessionStore.storeSession()` = 本地 `sessionCache.put()` + `JmqttCluster.putSession()`（→ Ignite PARTITIONED，backups=1，按主键写主分区与备份）。无 H2 二次落盘。

### 9.2 数据存储策略

| 数据 | 本地内存缓存 | Ignite 缓存 | 模式 / region | 创建时机 | 清理时机 |
|------|------------|------------|--------------|----------|----------|
| 会话状态 | sessionCache | `jmqtt-session` | PARTITIONED / hot / backups=1 | CONNECT | DISCONNECT / Session Expiry / 节点离开 |
| 订阅关系 | 订阅树 matcher | `jmqtt-subscription` | PARTITIONED / warm / backups=1 + SYNC | SUBSCRIBE | UNSUBSCRIBE / cleanStart / 节点离开 |
| 订阅正向索引 | ❌ | `jmqtt-subscription-index` | PARTITIONED / warm / backups=1 + SYNC | putSubscription 双写 | removeSubscription / clearSubscriptionsOfClient |
| 订阅反向索引 | ❌ | `jmqtt-subscription-broker-index` | PARTITIONED / warm / backups=1 + SYNC | putSubscription 双写 | 节点离开清理 |
| 保留消息 | ❌ | `jmqtt-retain` | PARTITIONED / cold / backups=1 | PUBLISH retain=1 | 同 topic 覆盖 / 遗嘱触发 |
| 遗嘱消息 | ❌ | `jmqtt-will` | PARTITIONED / cold / backups=1 | CONNECT 时 | DISCONNECT / 遗嘱触发 |
| 离线消息 | ❌ | `jmqtt-offline-msg` | PARTITIONED / cold / backups=1 | PUBLISH 时对方离线 | 客户端重连上线 |
| 定时任务 | timeouts Map（仅 owner 节点） | `jmqtt-schedule-task` | PARTITIONED / cold / backups=1 / TRANSACTIONAL | TimerUtil.add（绑定 owner） | cancel / 执行完成 / owner 宕机重分配 |
| SCRAM 用户 | ❌ | `jmqtt-user` | PARTITIONED / warm / backups=1 + SYNC + QueryEntity SQL 索引（表 `JMQTT_USER`） | Web 用户管理 / seed | deleteUser |
| 全局配置 | ❌ | `jmqtt-global-broker-config` | REPLICATED / warm | 启动 seed | — |
| QoS 1/2 过程消息 | inbound/outbound/secCache | ❌ | ❌ | PUBLISH 发出/收到 | ACK 收到 |

### 9.3 保留消息（Retain）

retain 消息直接读写 `jmqtt-retain` 缓存（不再有 RetainDispatcher 双队列）：

```
storeRetainMessage(topic, msg)  → retainCache.put(topic, msg)
clearRetainMessage(topic)       → retainCache.remove(topic)
getRetainMsg(topic):
  ├─ 无通配符 → retainCache.get(topic)
  └─ 含 + / # → ScanQuery 全表扫描 + topicMatches 过滤
```

订阅时的 retain 推送在 `Mqtt_3_4_subscription.subscribe()` 中同步调用 `getRetainMsg()` + `messageDispatcher.send()`。由于 retain 缓存在本地节点即可查（REPLICATED 或分区 + backups），无 Netty 阻塞的历史问题。缓存天然跨节点共享，无需额外的 RETAIN_BATCH 广播。

### 9.4 数据区（DataRegion）配置

`BrokerConfig.ignite` 定义 4 个 region，在 `JmqttCluster.createIgnite()` 中注入 `DataStorageConfiguration`：

| region | 持久化 | 用途 |
|--------|--------|------|
| `default` | 否 | 默认区（256MB） |
| `jmqtt-hot` | 否 | 会话等瞬态数据 |
| `jmqtt-warm` | 可配 | 用户凭证、全局配置 |
| `jmqtt-cold` | 是 | retain / will / offlineMsg / 订阅 / 定时任务（需持久化） |
| `jmqtt-volatile_` | 否 | 临时数据 |

每个节点的数据落在 `cluster.nodeDataPath/<currentNodeName>/db`，work 目录为同级 `/work`。`cleanStorageOnStart: true` 可在启动时清空该目录。

### 9.5 离线消息

离线消息存 `jmqtt-offline-msg`（key=clientId，value=List\<Message\>），PUBLISH 时对方离线则入缓存，客户端重连上线时拉取。`maxOfflineMsgNum` 限制单客户端最大离线消息数，超过时 trim 最早的消息。

---
## 10. 主题匹配

### 10.1 DefaultSubscriptionTreeMatcher

使用多叉树（Topic Tree）存储订阅关系：

```
root
├── $SYS/...
├── $share/
│   ├── groupA/topic/a
│   └── groupB/topic/b
├── test/
│   ├── +/
│   │   └── #
│   └── foo/bar
└── ...
```

**Token 规则**：
- `+` 匹配单层任意 token
- `#` 匹配后续所有 token（必须在末尾）
- `$share/group/topic` 共享订阅，匹配后按 group 名称分组
- `$SYS/` 系统主题，`$FILE/` 文件主题作为特殊前缀

### 10.2 匹配策略

1. 遍历路径：逐层 split `/` → 对每个 node 匹配 exact token / `+` / `#`
2. 共享订阅：同一 group 多个订阅者，**随机选一个**（策略可扩展）
3. 返回 `List<Subscription>`，支持一个 topic 匹配多个订阅者

### 10.3 性能优化（7 项）

| 优化项 | 原实现 | 新实现 | 效果 |
|--------|--------|--------|------|
| 遍历 children | `for (SubscriptionTreeNode child : children.values())` 全量遍历 | 先精准 `children.get(token)` 命中 exact 匹配，未命中再遍历通配符节点 | match 热点路径减少 50-70% 遍历 |
| split 复用 | innerIsMatch 对每个子节点都重新 split topic | split 一次后把 tokens 数组传入 innerIsMatch | 避免 O(子节点数) 次 split |
| subscribe 先 add 后遍历 | 先遍历 children 判断是否已存在，再 add | 先 add 再遍历判断是否新订阅 | 减少一次 HashMap 查询 |
| filterSharedSub 前置短路 | 在循环内部判断是否共享订阅 | 共享订阅 topic 在 match 入口处直接短路，不走树匹配 | 共享订阅路径提前退出 |
| Token intern 常量池 | 每次 match 创建新 String | Token 常量池 + `WeakReference` + 每 100 次清理空条目，预计算 hashCode | 减少 GC 压力 + HashMap 查找提速 |
| 随机数 | `Math.random()` | `ThreadLocalRandom.current()` | 避免多线程竞争 Random 全局锁 |
| innerIsMatch String 比较 | 用 Objects.equals 或额外方法包装 | 直接 `s1.equals(s2)` | 微优化，去掉方法调用开销 |

### 10.4 共享订阅 Bug 修复

**原问题**：`innerIsMatch` 中 isGroupToken 分支用发布 topic token 直接匹配 groupId 节点（`children.get(groupId).getValue()`），但共享订阅树结构是 `$share/groupId/realTopic`，groupId 节点下的子节点是 topic path，不是 groupId 自身，永远命不中。

**修复**：新增独立 `matchShareGroup` 方法，跳过 `$share` 和 `groupId` 两层后匹配真实 topic path：
```java
// 原错误：发布 topic 的 token 匹配 groupId 节点
SubscriptionTreeNode groupNode = children.get(tokens[1]);  // 永远为 null

// 修复：matchShareGroup 跳过 $share + groupId 两层，用真实 topic tokens 匹配
String[] realTokens = new String[tokens.length - 2];
System.arraycopy(tokens, 2, realTokens, 0, realTokens.length);
innerIsMatch(realTokens, 0, groupNode);  // groupNode 下是真实 topic 子树
```

---

## 11. Virtual Thread 使用模式

项目全链路使用 Java 21 Virtual Thread：

### 模式 1：单任务 VirtualThread

```java
Thread.startVirtualThread(() -> {
    JmqttContext.getCtrl(msg.fixedHeader().messageType())
        .processCtrl(ctx, msg);
});
```

**使用位置**：`NettyMqttHandler.channelRead()` — 每个 MQTT 报文用独立 VT 处理。

### 模式 2：VirtualThread Executor

```java
ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
executor.submit(new AsyncDispatcher(batch));
```

**使用位置**：`MessageDispatcher` — 批量消息分发。

### 注意事项

- Virtual Thread 做 IO 操作（H2 同步调用）会阻塞 Carrier Thread，但 H2 内存操作很快
- `newVirtualThreadPerTaskExecutor()` 自带线程池复用，适合 IO 密集型
- 避免长时间 CPU 密集型任务在 VT 上执行

---

## 12. 异常处理规范

### 12.1 异常类型

| 类型 | 场景 | 处理 |
|------|------|------|
| `BrokerException` | Broker 内部逻辑异常 | `BrokerException.of(Reason.XXX)` → 回复 MQTT 原因码 |
| `ConnectException` | 连接校验失败 | `ConnectException.of(MqttConnectReturnCode.XXX)` → CONNACK 拒绝 |
| `ConfigException` | YAML 配置缺失/非法 | 启动时抛出，阻止启动 |

### 12.2 兜底原则

- Ctrl 层 catch 所有异常，回复 MQTT 错误报文（不允许异常向上抛导致 channel 关闭）
- Ignite 缓存读写必须 try-catch 降级（集群关闭/节点离开时抛 `CacheInvalidStateException` 等）
- QoS 过程消息处理中，**网络发送失败不影响业务状态变更**（cache/release 先于 write）

---

## 13. TopicAlias — 主题别名双向映射

### 13.1 概述

MQTT 5.0 TopicAlias 是**双向独立**的压缩机制：
- **上行**（Client → Broker）：客户端在 PUBLISH 中带 TopicAlias（首次同时带完整 Topic），Broker 建立 alias→topic 映射，后续消息客户端可省略 Topic 只发 TopicAlias
- **下行**（Broker → Client）：Broker 主动为订阅方分配 TopicAlias（首次同时下发完整 Topic + TopicAlias），客户端建立 topic→alias 映射，后续 Broker 可省略 Topic 只发 TopicAlias

两边的 TopicAlias 编号空间**完全独立**，互不干扰。

### 13.2 类结构

```java
TopicAliasManager (静态工具类)
├── UP_ALIAS_MAP:   Map<String, Map<Integer, String>>  // 上行: clientId → (alias → topic)
├── UP_REVERSE_MAP: Map<String, Map<String, Integer>>  // 上行: clientId → (topic → alias) 反向索引
├── UP_COUNTER:     Map<String, AtomicInteger>         // 上行: clientId → 分配计数器
├── DOWN_ALIAS_MAP:   Map<String, Map<String, Integer>> // 下行: subClientId → (topic → alias)
├── DOWN_REVERSE_MAP: Map<String, Map<Integer, String>> // 下行: subClientId → (alias → topic) 反向索引
├── DOWN_COUNTER:     Map<String, AtomicInteger>        // 下行: subClientId → 分配计数器
├── getOrAssignUpAlias(clientId, topic, aliasMax)      // 上行: 获取已有或轮询分配新 alias
├── getUpAlias(clientId, alias)                        // 上行: 查 alias 对应 topic（入站 PUBLISH 处理）
├── getOrAssignDownAlias(subClientId, topic, aliasMax) // 下行: 轮询分配 alias，返回 int[2]
│     result[0] = alias 值
│     result[1] = 宣告状态 0=新分配(需同时下发完整Topic+TopicAlias) / 1=已宣告(只发TopicAlias)
└── clear(clientId)                                    // 断连时同步清理上行+下行全部映射
```

### 13.3 上行方向（Client → Broker）

**处理流程**：
```
Mqtt_5_message.handleMessage() 入站 PUBLISH:
  ├── message.topic() 非空 + TopicAlias == 0 → 正常 topic 消息，写入 UP_ALIAS_MAP 建立映射
  ├── message.topic() 非空 + TopicAlias != 0 → 同时带 topic + alias，更新映射
  └── message.topic() 为空 + TopicAlias != 0 → 查 UP_ALIAS_MAP 还原 topic
       └── UP_ALIAS_MAP.get(clientId).get(alias) 失败 → 丢弃（MQTT 5.0 规范：未知 alias 必须丢弃）
```

### 13.4 下行方向（Broker → Client）

**BrokerConfig 开关**：`enableDownTopicAlias = true`（默认开启，关闭后下行不注入 TopicAlias）

**处理流程**（`MessageUtil.getPubMessage` 五参数版本）：
```
构造出站 PUBLISH:
  ├── sessionStore.getSession(subClientId) → TOPIC_ALIAS_MAXIMUM
  ├── getOrAssignDownAlias(subClientId, topic, aliasMax):
  │     ├── 已存在 → 返回 [已分配alias, 1=已宣告]
  │     └── 不存在 → 轮询分配（DOWN_COUNTER 从 1 递增，超 aliasMax 回到 1，跳过已占用）
  │                   返回 [新alias, 0=新分配]
  ├── result[1] == 0 → payload.topic = 完整Topic + 注入 TopicAlias 属性 → 首次引用建映射
  └── result[1] == 1 → payload.topic = "" + 注入 TopicAlias 属性 → 客户端引用已有映射
```

**重发场景**：`getPubMessage(Message, false)` 双参数版本 `subClientId=null`，跳过下行别名逻辑，重发消息必带完整 Topic（因为断连时 TopicAliasManager 已清空下行映射）。

### 13.5 轮询分配算法

```java
int getOrAssignDownAlias(subClientId, topic, aliasMax) {
    // 1. 已分配过 → 直接返回
    Map<String, Integer> topicToAlias = DOWN_ALIAS_MAP.get(subClientId);
    if (topicToAlias != null && topicToAlias.containsKey(topic)) {
        return new int[]{topicToAlias.get(topic), 1};
    }
    // 2. 轮询新分配
    AtomicInteger counter = DOWN_COUNTER.computeIfAbsent(subClientId, k -> new AtomicInteger(1));
    Map<Integer, String> aliasToTopic = DOWN_REVERSE_MAP.computeIfAbsent(subClientId, k -> new HashMap<>());
    int start = counter.get();
    for (int i = 0; i < aliasMax; i++) {
        int candidate = ((start + i - 1) % aliasMax) + 1;
        if (!aliasToTopic.containsKey(candidate)) {
            // 占用
            aliasToTopic.put(candidate, topic);
            topicToAlias.put(topic, candidate);
            counter.set(candidate % aliasMax + 1);
            return new int[]{candidate, 0};
        }
    }
    // 满了 → 丢弃此次分配（保留完整 Topic）
    return new int[]{0, 1};
}
```

### 13.6 断连清理

`TopicAliasManager.clear(clientId)` 同步清理所有 6 个 Map：
- UP_ALIAS_MAP.remove(clientId) / UP_REVERSE_MAP.remove / UP_COUNTER.remove
- DOWN_ALIAS_MAP.remove(clientId) / DOWN_REVERSE_MAP.remove / DOWN_COUNTER.remove

---

## 14. MQTT 5.0 订阅选项

### 14.1 noLocal

**含义**：`SubscriptionOption.noLocal = true` 时，不将客户端自己发布的消息推送给它自己。

**MQTT X 使用场景**：同一 clientId 即发布又订阅，不想收到自己发的消息（典型自反馈回路抑制）。

**实现位置**：`MessageDispatcher.send()` 发送前过滤：
```java
if (Boolean.TRUE.equals(option.getNoLocal()) 
    && subscription.getClientId().equals(publishClientId)) {
    continue;  // 跳过该订阅者
}
```
集群中 clientId 全局唯一，不可能跨节点同 clientId，所以**不需要在 PublishCtrl 入口过滤**，只在 MessageDispatcher 一处过滤即可。

### 14.2 retainAsPublished

**含义**：`SubscriptionOption.retainAsPublished = true` 时，订阅者收到 retain 消息时 `RETAIN=1`，普通消息 `RETAIN=0`。

**默认 false**：订阅者不区分消息是否 retain，都正常收。

**实现**：构造出站 PUBLISH 时根据 SubscriptionOption 设置 retain header。

### 14.3 retainHandling

**含义**：控制订阅建立时是否向订阅者推送匹配的 retain 消息。

**三态语义**（MQTT 5 规范）：

| 值 | 名称 | 规范行为 |
|----|------|----------|
| 0 | SEND_AT_SUBSCRIBE | 订阅时发送所有匹配 retain 消息 |
| 1 | SEND_AT_SUBSCRIBE_IF_NOT_YET | 仅当该 topic 无活跃订阅时发送 |
| 2 | DONT_SEND | 不发送 retain 消息 |

**当前实现**：`Mqtt_3_4_subscription.subscribe()` 在写入订阅后调用 `messageDispatcher.pushRetainMessages(subscription, subTopic)`，该方法同步 `messageStore.getRetainMsg(subTopic)` 查 Ignite `jmqtt-retain` 缓存并逐条 `send()`。当前版本未对 `retainHandling` 做三态区分（统一按订阅推送），如需完整支持 MQTT 5 语义需在此处补充判断。

### 14.4 subscriptionIdentifier

**含义**：订阅者可在 SUBSCRIBE 报文中为每个订阅指定一个标识符，Broker 在向该订阅者发送 PUBLISH 时带上这个标识符。

**用途**：客户端通过标识符快速定位消息来自哪个订阅。

**实现**：`SubscriptionOption.subscriptionIdentifier` 存储，`MessageUtil.getPubMessage` 五参数版本中根据 subClientId + topic 查 identifier 注入出站 PUBLISH Properties。

---

## 15. BrokerConfig 配置项总览

### 15.1 Broker 配置

| 配置 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `maxOfflineMsgNum` | long | `1000` | 单客户端最大离线消息数，超过时自动 trim 最早的 |
| `maxSubscriptionsPerClient` | Integer | `50` | 单客户端最大订阅数（重复订阅同一主题不重复计数） |
| `maxSubscriptionLevel` | Integer | `20` | 订阅主题最大层级数（共享订阅剥离 `$share/{group}/` 后计数） |
| `externalAuth.enabled` | boolean | `false` | 外部 HTTP 连接认证总开关 |
| `externalAuth.mode` | String | `REPLACE` | `REPLACE`=跳过本地密码校验由外部决定；`APPEND`=本地通过后再调用外部 |
| `externalAuth.cacheEnabled` | boolean | `true` | 认证结果缓存开关（Caffeine，成功/拒绝 TTL 可分设） |
| `enableDownTopicAlias` | boolean | `true` | 下行 TopicAlias 总开关 |
| `enableDelayPub` | boolean | `true` | 延迟发布（`$delayed/*`）总开关 |
| `maxDelayPubConcurrency` | Integer | `65535` | 最大并发延迟消息数 |
| `maxSessionExpiryInterval` | Long | `4294967295` | MQTT 5 会话过期时间上限（秒） |
| `maxQos` | Integer | `2` | Broker 最大支持 QoS |
| `retainAvailable` | Boolean | `true` | 是否支持 retain 消息 |
| `sharedSubscriptionsAvailable` | Boolean | `true` | 是否支持共享订阅 |

### 15.2 新增异步 flush 线程配置

| 队列 | 容量 | 批量 | 窗口 | 用途 |
|------|------|------|------|------|
| `offlineFlushQueue` | 8192 | 100 | 10ms | LocalSessionStore 离线消息异步写 H2 |
| `scheduleFlushQueue` | 16384 | 100 | 10ms | ScheduleTaskScheduler 定时任务异步写 H2 |

---

## 16. 待实现清单

| 序号 | 功能 | 模块 | 状态 |
|------|------|------|------|
| 1 | Session Expiry 定时器 | timer | TimerUtil 已有，业务集成待做 |
| 2 | Will Delay 定时发送 | timer | TimerUtil.WILL handler 已有，业务集成待做 |
| 3 | 集群跨节点 PUBLISH 转发 | cluster | `PublishMessageHandler` 已注册 Handler，转发逻辑完成 |
| 4 | ~~BrokerConfig 全量暴露到 jmqtt.yml~~ | config | ✅ 已实现（新增 `enableDownTopicAlias`、`enableDelayPub`、`maxDelayPubConcurrency`） |
| 5 | Session 缓存内存条目主动清理 | store | 依赖会话过期 + 孤儿兜底扫描 |
| 6 | 测试用例 | 全模块 | 无 src/test 目录 |
| 7 | ~~订阅匹配性能优化~~ | subscribe | ✅ 已实现（7 项优化 + 共享订阅 bug 修复） |
| 8 | ~~MQTT 5 订阅选项 noLocal / retainHandling~~ | control | ✅ 已实现 |
| 9 | ~~TopicAlias 下行方向完整实现~~ | mqtt | ✅ 已实现（双向映射 + 轮询分配 + BrokerConfig 开关） |
| 10 | ~~延迟发布 `$delay`~~ | timer | ✅ 已实现（CAS 并发控制 + QoS 回复完成后拦截 + Ignite 缓存持久化） |
| 11 | ~~定时任务持久化~~ | timer | ✅ 已实现（`LocalDBScheduleTaskStorage` 读写 Ignite `jmqtt-schedule-task`） |
| 12 | ~~离线消息持久化 + maxOfflineMsgNum 自动 trim~~ | store | ✅ 已实现（Ignite `jmqtt-offline-msg`） |
| 13 | ~~共享订阅失效 Bug 修复~~ | subscribe | ✅ 已实现（matchShareGroup 独立方法） |
| 14 | ~~QUIC 传输支持（RFC 9220）~~ | netty | ✅ 已实现（QuicServer + Netty quiche + 零业务改动复用） |
| 15 | ~~Hazelcast → Ignite 迁移~~ | cluster | ✅ 已实现（8 缓存 + ContinuousQuery + messaging + 原生持久化） |
| 16 | retainHandling 三态完整支持 | control | 待做：当前订阅统一推送 retain，未区分 0/1/2 |
| 17 | 订阅缓存改非持久化区 | cluster | 建议：当前 0.0.2 配置仍在 cold 区，应改非持久化区避免 stale 订阅 |

---

## 17. MQTT 5 Enhanced Authentication — SCRAM

### 17.1 设计概述

JMQTT 实现了 MQTT 5.0 Enhanced Authentication 机制，采用 **SCRAM**（Salted Challenge Response Authentication Mechanism, RFC 5802）协议支持三种哈希算法：

| 机制 | 算法 | Java Algorithm |
|------|------|----------------|
| SCRAM-SHA-1 | SHA-1 | SHA-1 |
| SCRAM-SHA-256 | SHA-256 | SHA-256 |
| SCRAM-SHA-512 | SHA-512 | SHA-512 |

SCRAM 是一种**双向认证**机制：客户端证明自己知道密码（不上传明文），服务端也证明自己持有正确的密钥。

### 17.2 为什么不用 AUTH(Success) 报文

MQTT 5 规范中 `AUTH(Success)`（reason code `0x00`）**仅用于重新认证（re-authentication）场景**，不应在初始认证成功后发送。

正确的初始认证流程：
```
CONNECT → AUTH(Continue, server-first-message) → AUTH(client-final-message) → CONNACK(+server-signature)
                                                                      ↑
                                                          直接发 CONNACK，把 server-signature
                                                          放在 authenticationData 属性里
```

如果初始认证成功后先发 AUTH(Success) 再发 CONNACK，mqtt.js 客户端会因状态冲突报 `TypeError [ERR_INVALID_ARG_TYPE]`。

### 17.3 认证流程

```
Client (MQTTX/mqtt.js)                         Broker (JMQTT)
  │                                                │
  │── CONNECT ────────────────────────────────────►│
  │   properties:                                  │
  │     authenticationMethod = SCRAM-SHA-256       │── ConnectCtrl.handleEnhancedAuth()
  │     authenticationData   = "n,,n=user,r=..."   │   ├─ 解析 client-first-message
  │                                                │   ├─ 生成 server-nonce, combined-nonce
  │                                                │   └─ 构造 server-first-message
  │                                                │
  │◄── AUTH(Continue, r=...,s=...,i=...) ──────────│
  │   reasonCode = 0x18 (Continue)                 │   (server first message)
  │                                                │
  │── AUTH ───────────────────────────────────────►│
  │   reasonCode = 0x19 (Continue)                │── AuthCtrl.handleContinue()
  │   authenticationMethod = SCRAM-SHA-256         │   ├─ 解析 client-proof (client-final-message)
  │   authenticationData   = "c=biws,r=...,p=..." │   ├─ 验证 clientProof vs storedKey
  │                                                │   ├─ 计算 serverSignature
  │                                                │   └─ 将 serverSignature 存入 Channel attr
  │                                                │
  │◄── CONNACK(Success) ────────────────────────── │
  │   properties:                                  │── Mqtt_5_connect.verifySuccess()
  │     authenticationMethod = SCRAM-SHA-256       │   (从 Channel attr 取出 auth props 合并)
  │     authenticationData   = "v=server-sig"      │
```

### 17.4 类结构

```
auth/
├── JmqttAuth.java                    ← 认证接口（工厂方法 + 增强认证能力查询）
├── DefaultJmqttAuth.java             ← 默认实现，从 BrokerConfig 创建 SCRAM 用户
└── scram/
    ├── ScramMechanism.java           ← 枚举：SCRAM-SHA-1/256/512，封装 hash/HMAC
    ├── ScramState.java               ← 会话状态（nonce、phase、credentials 引用）
    ├── ScramServer.java              ← 核心算法（parseClientFirst / handleClientFirst / handleClientProof）
    ├── ScramPasswordVerifier.java    ← 凭证提供者接口
    └── DefaultScramPasswordVerifier.java ← 内存实现（Map<username+mechanism, Credentials>）

config/
└── ScramConfig.java                  ← SCRAM 配置（enable、迭代数、盐长度、超时等）

control/
├── ConnectCtrl.java                  ← 启动增强认证，解析 client-first-message
├── AuthCtrl.java                     ← 处理 AUTH 报文（Continue），验证 client proof
└── handler/Mqtt_5_connect.java       ← verifySuccess() 时从 Channel attr 取 server-signature 放入 CONNACK
```

### 17.5 SCRAM 算法核心步骤

```
用户注册时（一次性）：
  saltedPassword = PBKDF2(password, salt, iterations, SHA-N)
  clientKey      = HMAC(saltedPassword, "Client Key", SHA-N)
  storedKey      = HASH(clientKey, SHA-N)
  serverKey      = HMAC(saltedPassword, "Server Key", SHA-N)
  → 存储 (username, mechanism, salt, iterations, storedKey, serverKey)

认证时：
  1. Server: 生成 serverNonce, combinedNonce = clientNonce + serverNonce
  2. Client → Server: clientFinalMessage = "c=biws,r=combinedNonce,p=clientProof"
     (客户端自行计算 clientProof)
  3. Server:
     authMessage = clientFirstMessageBare + "," + serverFirstMessage + "," + clientProofWithoutP
     clientSig   = HMAC(storedKey, authMessage)
     clientProvided = BASE64_DECODE(p)
     serverStoredKey = clientProvided XOR clientSig
     reComputedStoredKey = HASH(serverStoredKey)
     验证 reComputedStoredKey == storedKey (constant-time compare) ✓
  4. Server → Client: serverSignature = HMAC(serverKey, authMessage)
     放在 CONNACK authenticationData = "v=" + BASE64(serverSignature)
```

### 17.6 配置项

```yaml
broker:
  scram:
    enable: true                           # 是否启用 SCRAM 增强认证
    supportedMechanisms:                   # 支持的机制列表
      - "SCRAM-SHA-1"
      - "SCRAM-SHA-256"
      - "SCRAM-SHA-512"
    iterations: 4096                       # PBKDF2 迭代次数
    saltLength: 16                         # 盐长度（字节）
    authTimeoutSec: 30                     # 认证超时时间（秒）
    maxAttempts: 3                         # 最大尝试次数
```

### 17.7 Channel 属性传递

SCRAM 认证是**跨报文有状态**的，通过 Netty Channel Attribute 在各 Ctrl 间传递状态：

| AttributeKey | 类型 | 创建位置 | 消费位置 | 用途 |
|---|---|---|---|---|
| `SCRAM_STATE_KEY` | `ScramState` | `ConnectCtrl` | `AuthCtrl` | nonce、phase、credentials 等会话状态 |
| `AUTH_PENDING_KEY` | `Boolean` | `ConnectCtrl` | `AuthCtrl` / `ConnectCtrl` | 标记当前连接是否处于认证中 |
| `PENDING_CLIENT_ID_KEY` | `String` | `ConnectCtrl` | `AuthCtrl` | 保存 clientId 供后续使用 |
| `CONNECT_MESSAGE_KEY` | `MqttConnectMessage` | `ConnectCtrl` | `AuthCtrl` | 认证完成后复用 CONNECT 消息 |
| `CONNECT_HANDLER_KEY` | `ConnectHandler` | `ConnectCtrl` | `AuthCtrl` | 认证完成后调用完整连接建立流程 |
| `CONNACK_AUTH_PROPS_KEY` | `MqttProperties` | `AuthCtrl` | `Mqtt_5_connect` | 认证成功后存放 authenticationMethod + authenticationData |

### 17.8 关键设计决策

| 决策 | 原因 |
|------|------|
| 认证成功直接发 CONNACK，不发 AUTH(Success) | MQTT 5 规范：AUTH(Success) 仅用于 re-auth，初始认证应直接 CONNACK |
| server-signature 放在 CONNACK 的 authenticationData 里 | 与 EMQX 等主流 Broker 行为一致，客户端 mqtt.js 能正确处理 |
| storedKey 比对使用 constant-time compare | 防止时序侧信道攻击 |
| ScramServer.parseKv() 用 HashMap 解析 key=value 对 | 避免手工 split 出错 |
| 默认内存存储（DefaultScramPasswordVerifier） | 可替换为数据库实现，支持多节点共享 |
| SCRAM 算法日志默认 debug 级别 | 生产环境不打印敏感算法中间态，排查时可临时开启 |

---

## 18. QUIC 传输支持（RFC 9220 MQTT over QUIC）

### 18.1 设计概述

JMQTT 支持 **MQTT over QUIC（RFC 9220）**，基于 Netty 4.2.16 内置的 `netty-codec-native-quic`（Cloudflare quiche 实现）。QUIC 强制 TLS 1.3，基于 UDP，在移动 IoT、弱网、跨境等场景下相比 TCP 有显著优势。

**核心设计决策：零业务改动复用。** `QuicStreamChannel extends DuplexChannel extends Channel`，QUIC Stream 在 Netty 中就是一个标准的 `Channel`，因此所有现有的 MQTT Pipeline（Decoder → Handler → Ctrl）完全不需要任何修改。

### 18.2 架构

```
Client (MQTT over QUIC)                        Broker (JMQTT)
  │                                               │
  │──── UDP Datagram (QUIC Connection) ───────────►│
  │                                               │
  │  ├── QuicConnection (客户端 IP + Connection ID) │
  │  │                                            │
  │  │  ├── Stream-0 (双向, 一个 MQTT 会话)       │
  │  │  │   │                                     │
  │  │  │   │  QuicStreamChannel extends Channel  │
  │  │  │   │   ┌─────────────────────────────┐  │
  │  │  │   │   │ Netty Pipeline (与 TCP 相同) │  │
  │  │  │   │   │  MqttDecoder                 │  │
  │  │  │   │   │  MqttEncoder                 │  │
  │  │  │   │   │  NettyConnectHandler          │  │
  │  │  │   │   │  MqttHandler (VirtualThread)   │  │
  │  │  │   │   └─────────────────────────────┘  │
  │  │  │   │                                     │
  │  │  │   └── CONNECT → CONNACK → PUBLISH → ... │
  │  │  │                                         │
  │  │  ├── Stream-1 (另一个 MQTT 会话)            │
  │  │  │   └── ...                               │
  │  │  │                                         │
  │  │  └── Stream-N ...                          │
  │                                               │
  │  └── QuicConnection (另一个客户端)              │
  │      └── Stream-0 ...                         │
```

### 18.3 与 TCP 的对比

| 维度 | TCP / SSL-TCP | QUIC |
|------|---------------|------|
| **底层协议** | TCP（内核实现） | UDP（用户态 quiche） |
| **握手 RTT** | 2-3 RTT（TCP 握手 + TLS） | 0-RTT（会话复用）或 1-RTT |
| **队头阻塞** | 有（单字节序） | 无（多 Stream 独立） |
| **连接迁移** | 不支持（IP 变了断连） | ✅ Connection ID 标识，IP 变化无缝续接 |
| **TLS 版本** | TLS 1.2 / 1.3 可选 | **强制 TLS 1.3** |
| **加密** | 可选（明文 TCP） | **强制加密** |
| **拥塞控制** | 内核固定（CUBIC/BBR） | 可运行时切换 |
| **传输开销** | 较低（内核高效实现） | 略高（用户态实现） |

### 18.4 核心类结构

```
netty/
├── NettyServer.java        ← 主启动器，持有 QuicServer 实例
└── QuicServer.java         ← QUIC 独立服务器

QuicServer 关键成员:
├── quicGroup: EventLoopGroup             ← UDP DatagramChannel 专属事件循环组
├── serverChannel: Channel                ← UDP ServerChannel
├── nettyEventExecutor: ChannelEventExecutor  ← 与 NettyServer 共享（同实例）
├── executorService: ExecutorService      ← 与 NettyServer 共享（同实例）
├── buildQuicSslContext()                 ← QUIC 专用 SSL 上下文（TLS 1.3, ALPN=mqtt）
└── buildQuicChannelInitializer()         ← Pipeline 初始化（与 TCP 相同的 Handler）
```

### 18.5 QUIC 配置

```yaml
netty:
  enableQuic: false        # QUIC 总开关（默认关闭）
  quicPort: 14567          # QUIC UDP 端口

# TLS 配置复用 Netty SSL TCP 的证书（netty.sslTcpPort 相关配置）
# QUIC 强制 TLS 1.3，使用 boringssl 实现
```

### 18.6 共享资源设计

QuicServer 与 NettyServer **共享两个关键资源**，避免重复创建：

| 资源 | 共享方式 | 原因 |
|------|----------|------|
| ChannelEventExecutor | NettyServer 创建后直接传给 QuicServer | 所有传输层的 channelActive/Inactive 事件都往同一个队列 putEvent()，一个线程统一分发 |
| ExecutorService | NettyServer 创建后直接传给 QuicServer | Ctrl 处理都是 executorService.submit(() -> ctrl.processCtrl(...))，无独立必要 |

**无法共享的资源**：QUIC 需要独立的 EventLoopGroup，因为底层用 DatagramChannel（UDP），与 TCP 的 NioServerSocketChannel 是不同类型。

### 18.7 TLS 配置

QUIC 强制 TLS 1.3，JMQTT 使用 `netty-tcnative-boringssl-static`：

```java
QuicSslContextBuilder.forServer(privateKey, certChain)
    .applicationProtocols("mqtt")     // ALPN 宣告 MQTT 协议
    .sessionTimeout(24h)             // 会话票据超时（支持 0-RTT）
    .build();
```

SSL 证书与 SSL-TCP 端口复用同一套配置（NettyConfig 中 sslCertPath / sslPrivateKeyPath）。

### 18.8 连接模型：1 QUIC Connection = N 个 MQTT 会话

```
一个 UDP DatagramSocket 上承载多个 QUIC Connection（不同客户端）：
  ├── Client A → QuicConnection(ID=aaa)
  │     ├── Stream-0 → MQTT Session (clientId=dev-001)
  │     └── Stream-1 → MQTT Session (clientId=dev-002)
  ├── Client B → QuicConnection(ID=bbb)
  │     └── Stream-0 → MQTT Session (clientId=car-003)
  └── ...

每个 QuicStreamChannel 触发独立的 channelActive/Inactive 事件
→ NettyConnectHandler 正常建立/断开 ClientSession
→ 业务代码完全不感知传输层差异
```

### 18.9 Native 库加载

QUIC 依赖 Cloudflare quiche 的 native 库，打包在 `netty-codec-native-quic` 中：

```
io.netty:netty-codec-native-quic:4.2.16.Final (pom, runtime scope)
├── netty-codec-classes-quic      ← Java 类
├── netty-codec-native-quic:windows-x86_64  ← Windows DLL
├── netty-codec-native-quic:linux-x86_64    ← Linux .so
└── netty-codec-native-quic:osx-x86_64      ← macOS .dylib
```

运行时自动根据 OS + Arch 加载正确的 native 库，`Quic.ensureAvailability()` 会验证加载成功。

### 18.10 使用场景推荐

| 场景 | QUIC | TCP | 原因 |
|------|------|-----|------|
| 移动 IoT（WiFi↔4G↔5G 切换） | ✅ | ❌ | 连接迁移，会话不中断 |
| 弱网 / 跨境 / 高 RTT | ✅ | ⚠️ | 0-RTT 重连，无队头阻塞 |
| 多 Topic 并行推送 | ✅ | ❌ | 多 Stream 独立，告警不被遥测阻塞 |
| 运营商 UDP 穿透 | ✅ | ⚠️ | UDP 443 穿透率更高 |
| 局域网有线 | 一般 | ✅ | TCP 更成熟，QUIC 开销略大 |
| 资源受限嵌入式 | ❌ | ✅ | QUIC 额外用户态开销 |

### 18.11 与现有业务代码的零侵入

QUIC 支持的核心设计优势是**业务代码完全不需要修改**：

| 代码位置 | 原来怎么用 | QUIC 下怎么用 | 是否改 |
|----------|-----------|--------------|--------|
| ChannelHelper.getRemoteAddr(Channel) | TCP SocketChannel | QuicStreamChannel ✅ | ❌ |
| ChannelUtil.getClientId(Channel) | TCP Channel | QuicStreamChannel ✅ | ❌ |
| NettyConnectHandler channelActive/Inactive | TCP 事件 | QuicStreamChannel 事件 ✅ | ❌ |
| MessageDispatcher write() | session.getCtx().writeAndFlush() | QuicStreamChannel Pipeline 直接写 ✅ | ❌ |
| 所有 Ctrl 类 processCtrl() | ChannelHandlerContext | QuicStreamChannel 的 Context ✅ | ❌ |
| 集群消息转发 | Ignite messaging | 完全独立于传输层 ✅ | ❌ |

## 19. ACL 权限控制（基于 clientId / username）

### 19.1 规则模型

独立缓存 `jmqtt-acl`（`PARTITIONED + backups=1 + ATOMIC + WARM + SYNC`，`QueryEntity` SQL 表 `JMQTT_ACL`），不挂在 `UserCredentials` 上，因为 clientId 维度可能没有用户名且同一主体可对应多条规则。

`AclRule`（普通 POJO，禁止 record）：`id`、`principalType`（`USERNAME` / `CLIENT_ID`）、`principal`（支持 `*` 通配该类主体）、`action`（`CONNECT` / `PUBLISH` / `SUBSCRIBE`）、`topicFilter`、`effect`（`ALLOW` / `DENY`）、`priority`、`enabled`、`remark`、时间戳。

判定顺序：汇总 `USERNAME` 与 `CLIENT_ID` 两类规则并集 → **显式 DENY 优先** → `priority` 升序 → 主题具体度降序（按展开后的 filter 计算）→ 未命中取 `broker.aclDefaultAllow`（默认 `true`，正式启用 ACL 后建议关闭）。

`topicFilter` 支持 `${clientId}`、`${username}` 占位符（如 `device/${clientId}/#`、`user/${username}/data`），在每次判定时按当前连接身份展开后再执行匹配/子集判定；仅允许这两个占位符（保存时校验），身份缺失或身份值含 `+`/`#` 通配符时该规则不命中，避免权限放大。

### 19.2 身份传播与判定点

- `ClientSession.username`、`ChannelUtil.usernameAttr` 与 `SessionState.username` 统一保存认证身份；SCRAM 增强认证取 `ScramState.getUsername()`，在 `AuthCtrl.handleContinue` 调用 `verifySuccess` 前写入，避免 CONNECT payload 用户名为空导致身份丢失。
- `JmqttAuth` 扩展 `connectVerify` 与带 `username` 的 `publishVerify` / `subscribeVerify`，`DefaultJmqttAuth` 委托 `ClusterAclStore`。
- CONNECT：`ConnectCtrl`（5.0 返回 `CONNECTION_REFUSED_NOT_AUTHORIZED_5` / 3.1.1 返回 `0x05`）与 `AuthCtrl` SCRAM 成功后。
- PUBLISH：`Mqtt_3_4_message.checkMessage`；延迟主题按 `$delayed/{s}/{realTopic}` 的 `realTopic` 判定，到期后 `TimerUtil` 再判一次；5.0 QoS1/2 回 PUBACK/PUBREC `0x87` 不断连，其它断连。
- SUBSCRIBE：`Mqtt_3_4_subscription.handleSubscription` 逐条生成 SUBACK（5.0 `0x87` / 3.1.1 `0x80`），拒绝项不落订阅也不推保留消息；订阅准入使用 `TopicFilterUtil.isSubset`，防止授权 `sensor/+` 却订阅 `sensor/#`。
- 下发侧：`MessageDispatcher.send`、`ReSendDispatcher` 离线重发按实际消息 topic 二次校验（无 SUBSCRIBE 规则时零开销快路径）。

### 19.3 集群同步与存量订阅回收

各节点用 CQ 维护 `ConcurrentHashMap<PrincipalKey, List<AclRule>>` 本地快照，判定零网络 I/O；规则 CRUD 另走 Ignite Messaging 广播，触发快照刷新与 `revokeDeniedSubscriptions()`。回收只处理本节点 `brokerId` 下的订阅，避免跨节点删 `subscriptionCache` 导致 owner 本地订阅树收不到 REMOVED 事件。

控制台：`/jmqtt-api/acl-rules`（查询对登录用户开放，写操作仅超管），前端「系统设置 → ACL 权限」；`broker.aclDefaultAllow` 作为即时生效 switch 在「MQTT 配置 → 功能开关」中维护。

## 20. 黑名单封禁（基于 clientId / username / IP）

### 20.1 规则模型与判定

独立缓存 `jmqtt-blacklist`（`PARTITIONED + backups=1 + ATOMIC + WARM + SYNC`，`QueryEntity` SQL 表 `JMQTT_BLACKLIST`，对 `type`/`value`/`expireAt` 建索引），与 ACL 解耦：ACL 是主题级授权，黑名单是连接级「一票否决」。

`BlacklistEntry`（普通 POJO，禁止 record）：`id`、`type`（`CLIENT_ID` / `USERNAME` / `IP`）、`value`（精确值；IP 支持精确地址或 CIDR，如 `192.168.1.0/24`、`2001:db8::/32`）、`enabled`、`expireAt`（毫秒时间戳，0 表示永久）、`reason`、`createdBy`、`updatedBy`、时间戳。

三类规则为 **OR 关系**，任一启用的未过期规则命中即拒绝；过期判定在读路径执行（`expireAt > 0 && expireAt <= now` 即不命中）。`IpMatcher` 仅解析 IP/CIDR 字面量，绝不触发 DNS；IPv4-mapped IPv6 归一化为 IPv4，保存 CIDR 时主机位清零。`ChannelHelper.getRemoteIp()` 从 `InetSocketAddress` 提取纯 IP（不含端口）。

### 20.2 双阶段挂载与拒绝码

- **阶段 1（认证前）**：`ConnectCtrl` 与 `handleEnhancedAuth` 调用 `blackListVerify(remoteIp, clientId)`，先挡 clientId / IP，避免把认证开销浪费在已封禁连接上。
- **阶段 1b（SCRAM 用户名可知时）**：`handleEnhancedAuth` 解析出 `ScramState.getUsername()` 后提前按 username 复核。
- **阶段 2（认证后）**：`ConnectCtrl` 常规路径与 `AuthCtrl.handleContinue`（取 `ScramState.getUsername()`）在 `connectVerify` 前按真实 username 复核。
- **拒绝码按版本分流**：`Mqtt_5_connect.bannedReturnCode()` 返回 `CONNECTION_REFUSED_BANNED`（`0x8A`）；`Mqtt_3_4_connect` 返回 `CONNECTION_REFUSED_NOT_AUTHORIZED`（`0x05`，3.1.1 无 0x8A）。

### 20.3 集群同步与在线踢出

各节点通过 CQ 维护按 `type` 分组的本地快照，判定零网络 I/O；规则 CRUD 另走 Ignite Messaging 广播，CQ 回调只更新本地内存、绝不写缓存。规则变更（新增/启用/编辑）后异步执行 `kickBlockedSessions()`：本节点命中会话直接 `ClientDisconnectUtil.disconnectLocal()`，集群其它节点命中会话按 `SessionState.brokerId` 单播 `CLIENT_DISCONNECT` 至 owner 节点；5.0 发 DISCONNECT `0x98`，3.x 直接关连接，走正常下线流程。解封无需额外动作，下次 CONNECT 自然放行。

控制台：`/jmqtt-api/blacklist`（分页查询支持 `type`/`status`/`keyword` 过滤，CRUD + 启停，查询对登录用户开放，写操作仅超管），前端「系统设置 → 黑名单管理」已由 mock 数据切换为真实接口；「客户端管理 → 操作栏 → 加入黑名单」弹窗可一键按 CLIENT_ID / USERNAME / IP（从 `address` 提取并支持 CIDR）预填并创建封禁规则，支持永久与限时，仅超管可操作。

## 21. 订阅限额（单客户端订阅数 / 主题层级）

### 21.1 配置项

`BrokerConfig` 新增 `maxSubscriptionsPerClient`（默认 `50`）与 `maxSubscriptionLevel`（默认 `20`），由 `ConfigSync` 自动纳入 `jmqtt-global-broker-config` 集群全局配置，无需重启；控制台「MQTT 配置 → 订阅配置」可编辑，范围分别为 `1 ~ 10000` 与 `1 ~ 128`，仅超管可改。

### 21.2 校验与拒绝码

`SubscriptionLimitValidator.validate()` 在 `Mqtt_3_4_subscription.handleSubscription`（MQTT 3.1/3.1.1/5.0 共用）中于 ACL 判定前逐条执行：

- **层级超限**：`TopicFilterUtil.topicLevelCount()` 按 `/` 分隔计数（保留空层级，如 `a/b/` 为 3 层），共享订阅先剥离 `$share/{group}/` 前缀；超限返回 SUBACK `0x8F`（Topic Filter invalid，仅 5.0）/ `0x80`（3.x）。
- **数量超限**：以 `sessionStore.getSubscriptions(clientId)` 现有订阅主题集合为基数，同一 SUBSCRIBE 报文内重复主题以及重订阅已有主题均不重复计数；超限时返回 SUBACK `0x97`（Quota exceeded，仅 5.0）/ `0x80`（3.x）。

限额拒绝逐条返回 SUBACK 失败原因码，不关闭连接、不影响同报文中其它订阅，也不推送保留消息；配置值 `<= 0` 视为不限。调低上限不会主动清理已有订阅，待客户端退订或会话过期后逐步低于上限。

## 22. 外部 HTTP 连接认证

### 22.1 配置与同步

`BrokerConfig.externalAuth`（`ExternalAuthConfig`，普通 POJO）由 `ConfigSync` 自动纳入 `jmqtt-global-broker-config` 集群全局配置，页面保存后广播到全部节点、无需重启。核心参数：`enabled`（默认 `false`）、`url`（仅 http/https，≤1024 字符）、`mode`（默认 `REPLACE`，可选 `APPEND`）、`failPolicy`（`DENY`/`ALLOW`，默认 `DENY`）、`headers`（静态请求头键值列表，禁止 Host/Content-Length/Connection/Transfer-Encoding）、`bodyTemplate`（默认 JSON 模板，支持 `${clientId}`/`${username}`/`${password}`/`${remoteIp}`/`${protocolVersion}`/`${cleanStart}`/`${keepAlive}`，在引号内做 JSON 字符串转义，保存时样例渲染校验）、超时（`connectTimeoutMs=1000` / `responseTimeoutMs=3000` / `leaseTimeoutMs=500` / `retries=0`）、HttpClient5 连接池（`poolMaxTotal=200` / `poolMaxPerRoute=200` / `idleTimeoutMs=60000` / `maxConnLifeMs=300000` / `validateAfterInactivityMs=2000` / `tlsInsecureSkipVerify=false`）、认证缓存（`cacheEnabled=true` / `cacheSuccessTtlSec=60` / `cacheDenyTtlSec=10` / `cacheMaxSize=10000`）。

### 22.2 认证链路与豁免

- 常规 CONNECT（`ConnectCtrl`）：`versionVerify → clientIdVerify → 黑名单① → [本地密码校验 / 外部替代] → 黑名单② → connectVerify(ACL) → 外部 HTTP → keepAliveVerify → verifySuccess`。
- `REPLACE`（默认）跳过 `DefaultJmqttAuth.authentication`（不查本地用户表），由外部服务唯一决定认证结果；`APPEND` 先本地校验通过再调用外部服务。
- **内置管理员豁免**：`username.equals(broker.user)` 时两种模式均走本地密码校验且完全不调用外部服务；匿名连接由 `broker.anonymous` 控制，不调用外部服务。
- SCRAM 增强认证（`AuthCtrl.handleContinue`）：本地 SCRAM 校验通过后追加外部调用，两种模式均执行；内置管理员豁免；拒绝时返回 CONNACK `0x87`（异常兜底 `0x88`）。
- 拒绝码：业务拒绝（`200 allow=false` / `401` / `403`）→ 5.0 `0x87`、3.x `0x05`；超时/5xx/非 JSON/连接失败且 `failPolicy=DENY` → 5.0 `0x88`、3.x `0x03`。

### 22.3 客户端与认证缓存

`ExternalAuthClient` 单例持有 `AtomicReference`/volatile 配置指纹驱动的 `PoolingHttpClientConnectionManager`（HttpClient5 5.4.4，经 shade 打入 core jar），配置变更时懒重建并异步关闭旧连接池；`Broker.shutdown()` 统一释放。请求/响应体上限 16KB，`message` 截断 200 字符，密码与敏感头不进日志。

Caffeine 认证缓存（独立 Cache 实例，非 `CacheHelper`）：

- Key = `SHA-256(cacheFingerprint + 渲染后 JSON 请求体 + remoteIp)`，密码仅以摘要参与、不落明文；配置（URL/模板/请求头）变更即自动失效。
- 仅缓存明确业务判定（`200 allow=true/false`、`401/403`），成功 TTL 默认 60s、拒绝 TTL 默认 10s；超时/5xx/非 JSON/failPolicy 兜底结果不缓存。
- `Cache.get(key, mappingFn)` 保证同 key 并发单飞；缓存仅作用于外部 HTTP 层，黑名单与 ACL 实时判定。
- `LongAdder` 统计 `total/allow/deny/error/timeout/cacheHit/cacheMiss` 与缓存/连接池快照，管理端只读展示并支持超管清空本节点缓存。

### 22.4 管理接口与页面

控制台「Webhook 配置 → 外部 HTTP 认证」支持分区保存、开关即时生效、请求头增删（明文回显，默认掩码展示且可点眼睛切换；清空值并保存即置空）、测试连接与缓存清空/统计，并在请求体模板下方展示「接口返回示例与说明」（放行/拒绝/401·403 示例及状态码、MQTT CONNACK、缓存判定表）；Webhook 配置页已移除原先的 mock Webhook 卡片与响应格式说明。接口：`GET/PUT /jmqtt-api/broker-config`（`externalAuth` 嵌套对象）、`POST /jmqtt-api/broker-config/external-auth/test`、`POST /jmqtt-api/broker-config/external-auth/cache/clear`、`GET /jmqtt-api/broker-config/external-auth/stats`；写操作仅超管。

## 23. 业务页面设置抽屉

四个业务页面通过统一的 `PageSettingsDrawer` 右侧抽屉维护与「MQTT 配置」等效的 `BrokerConfig` 字段，打开时拉取 `GET /jmqtt-api/broker-config`，开关切换立即调用 `PUT /jmqtt-api/broker-config` 生效，数值项点「保存」提交；所有修改经 `ConfigSync` 同步全集群，非超管只读。

| 页面 | 可配置项 |
|------|----------|
| 延时消息管理 | `enableDelayPub`（启用延时发布）、`maxDelayPubConcurrency`（延迟发布最大并发数 1~65535） |
| 离线消息管理 | `maxOfflineMsgNum`（单客户端最大离线消息数 1~1000000）、`defaultSessionTimeout`（会话过期间隔 0~2147483647 秒） |
| 保留消息管理 | `retainAvailable`（支持保留消息） |
| 订阅管理 | `wildcardSubscriptionAvailable`、`sharedSubscriptionAvailable`、`subscriptionIdentifierAvailable`、`maxSubscriptionsPerClient`（1~10000）、`maxSubscriptionLevel`（1~128） |

`LocalSessionStore.maxOfflineMsgNum` 已由 `final` 改为可变字段（保留构造期兜底值），`getMaxOfflineMsgNum()` 始终优先读取集群全局配置，因此调大/调小上限后新消息入库即按新值裁剪。

## 24. 集群管理页面（真实拓扑与缓存监控）

控制台「集群管理」（`/monitor/nodes`）已由 `mockApi` 切换为 Ignite 真实只读巡检数据，支持 **10s 自动刷新开关**（偏好存 localStorage）与手动刷新。

**core 门面**：`com.jmqtt.core.cluster.ClusterInspectionService`，提供 `summary()` / `nodes()` / `nodeDetail(brokerId)` / `caches()`：
- 节点数据来自 `ignite.cluster().nodes()` 与 `ClusterMetrics`（角色取用户属性 `jmqtt.role`，brokerId 取 `consistentId()`，baseline 集合取 `currentBaselineTopology()`）；CPU 为节点 CPU 负载（0~1），堆内存为 JVM 堆使用量/百分比。
- 在线连接数与订阅数通过 `sessionCache` / `subscriptionCache` 各一次**无 filter 的 `ScanQuery`**，在 Java 侧按 `brokerId` 归集（禁止自定义 Ignite lambda filter，避免 `SerializedLambda` 反序列化失败）；`SessionState.state == ONLINE` 计连接，`Subscription.brokerId` 计订阅。
- 节点详情抽屉中，仅本节点附带启动期 `ClusterConfig` 只读快照，与 `BrokerConfigVO.clusterConfig` 口径一致。
- 缓存监控来自 `ignite.cacheNames()` + `CacheConfiguration` + `cache.metrics()`；`ClusterCacheRegistry.createCache()` 新建缓存时开启 `setStatisticsEnabled(true)`，命中率在统计就绪后展示。条目数与命中率为查询节点本地指标，PARTITIONED 缓存含本节点备份分区。
- 所有 Ignite 读写均 try-catch 就地降级，集群关闭/节点离开期间返回空列表或 `UNKNOWN`，不向管理端抛 500。

**管理接口**（登录用户可读，无写操作）：`GET /jmqtt-api/cluster/summary`、`/cluster/nodes`、`/cluster/nodes/{brokerId}`、`/cluster/caches`，由 `ClusterController` 提供。页面概览卡展示集群状态、在线节点（Keeper/Worker 拆分）、在线连接总数、订阅总数与缓存数；节点列表支持搜索与角色/范围筛选；缓存监控区支持名称筛选。

**边界**：不提供动态上下线、角色切换或 `ClusterConfig` 热改；这些均为启动期进程级参数（`ClusterConfig` 标有 `@LocalConfig`，不参与 `ConfigSync`），热改会破坏 baseline 与分区数据。

## 25. 消息统计（累计持久化 + 实时速率）

### 25.1 口径与埋点

核心原则：**上行只在 PUBLISH 入口计一次，下行只在最终 `writeAndFlush` 出口计一次**；跨节点 unicast 属中间搬运，不参与计数。

| 指标 | 计数点 | 边界 |
|------|--------|------|
| 上行消息/流量（按原发布 QoS 0/1/2 分桶） | `Mqtt_3_4_message.handleMessage()`（QoS0）、`handleQos1Internal()`（QoS1）、`Mqtt_3_4_message` / `Mqtt_5_message.handleQos2()` 首次分支（QoS2） | ACL 拒绝、报文超限、TopicAlias 错误、MQTT5 ReceiveMaximum 配额不足均不计入；QoS2 重发（`existInboundMsg`）走独立 `dupInbound` |
| 下行消息/流量（按实际投递 QoS = `min(pub.qos, sub.qos)` 分桶） | `MessageDispatcher.write()` 中 `writeAndFlush` 之前 | 被 ACL 拦截、配额获取失败、超 `maxPackageSize`、消息过期丢弃均不计入；字节数为重新编码后的 PUBLISH 报文长度 |
| 离线入队 / 重连补发 | `MessageDispatcher.storeOffline()` / `ReSendDispatcher.dispatcherMessage()` | 独立计数，默认不并入下行；`metrics.includeResendInDownlink=true` 时查询层把补发计入下行累计 |

流量口径为 **MQTT 应用层 PUBLISH 报文字节数**（`MessageUtil.getTotalPacketSize`），不含 TCP/TLS/WebSocket 帧头，不含 CONNECT/SUBSCRIBE/PUBACK/PINGREQ 等控制报文；下行可能启用 TopicAlias 或注入 SubscriptionIdentifier，故上下行字节数不必然相等。

### 25.2 采集与持久化分层

- **L1 本地无锁累加器**：`com.jmqtt.core.mqtt.metrics.MessageMetricsCollector` 单例，按 `node` / `clientId` / `clientId + ":" + topic`（与 `SubscriptionVO.id` 一致）三个维度持有 `MetricsCounter`（15 个 `LongAdder`），热路径零锁、零 Ignite I/O。
- **速率与趋势**：`HashedWheelTimer` 每秒 tick 计算 1s 增量并归一化实际间隔；节点级保留最近 60 个 1s 槽位环形缓冲，并写入 `jmqtt-metrics-trend`（VOLATILE 区、每节点 1 条，不持久化）。客户端/订阅级只保留当前 1s 速率。
- **累计持久化**：`jmqtt-metrics`（`ClusterCacheRegistry`，`PARTITIONED + backups=1`、`ATOMIC`、**COLD 区**、`SYNC` rebalance、统计开启）。每 `flushIntervalSec`（默认 5s）计算与上次 flush 的 delta，经静态顶层类 `MetricsAccumulateProcessor`（`CacheEntryProcessor`，非 lambda，规避 `SerializedLambda` 反序列化失败）原子累加到 Ignite，同时覆盖各维度最近速率字段；TTL 淘汰内存维度前先冲刷未落盘增量；`JmqttBroker.shutdown()` 在 `JmqttCluster.shutdown()` 之前做最终同步 flush。
- **Value 与普通 POJO**：`MetricsCounterSnapshot` 实现 `Serializable`，含上下行累计消息/字节/QoS 0/1/2 拆分、dupInbound、offlineEnqueued、resend 及 10 个速率字段；禁用 Java record（BinaryMarshaller 红线）。所有 Ignite 读写 try-catch 就地降级。
- **Key 规则**：`node:{brokerId}` / `client:{brokerId}:{clientId}` / `sub:{brokerId}:{clientId}:{topic}`。集群累计 = Σ 全部 `node:*`（含已下线节点历史，backups=1 保证不丢）；速率与 60s 趋势只汇总在线 `consistentId` 白名单。节点正常 shutdown 不删除自己的 key。

### 25.3 配置

`BrokerConfig.MetricsConfig`（经 `ConfigSync` 集群同步，MQTT 配置页「消息统计配置」区）：`enabled=true`、`persist=true`、`tickIntervalSec=1`、`flushIntervalSec=5`、`historySeconds=60`、`clientTtlSec=300`、`subscriptionTtlSec=300`、`maxTrackedClients=50000`、`maxTrackedSubscriptions=100000`、`includeResendInDownlink=false`。`enabled=false` 时热路径直接 return，已有累计保留；开关即时生效，数值项点保存。

### 25.4 接口与页面

`MetricsInspectionService`（core 只读门面）+ `MetricsController`（`/jmqtt-api/metrics`）：

| 接口 | 说明 |
|------|------|
| `GET /metrics/overview?scope=cluster\|local` | 上下行速率/累计/QoS 拆分、60s 趋势、在线节点数 |
| `GET /metrics/nodes`、`/nodes/{brokerId}` | 节点速率/累计对比与单节点 60s 趋势（离线节点只显示累计） |
| `GET /metrics/clients?page=&pageSize=&keyword=&sortBy=`、`/clients/{clientId}` | 客户端维度分页与详情（按 clientId 跨节点聚合） |
| `GET /metrics/subscriptions?page=&pageSize=&clientId=&topic=&sortBy=` | 订阅维度分页，含已退订历史累计 |
| `POST /metrics/reset?scope=cluster\|local` | 仅超级用户；同时清内存与 COLD 区持久化 key，并广播各节点清内存 |

控制台「监控 → 消息统计」（`/monitor/metrics`）支持全集群/本节点切换、10s 自动刷新开关（localStorage）、60s 趋势折线、**仅节点维度统计表**与累计重置二次确认；客户端/订阅维度 API 保留供统计卡片与订阅列表使用，页面不再展示维度页签。`Dashboard.tsx` 已由 `mockApi` 切换为真实统计与集群/用户/消息接口；客户端详情概览「消息统计」卡片直接绑定 `/metrics/clients/{clientId}`（接收/发送消息、累计流量、消息速率、QoS 拆分，10s 轮询速率，无历史统计时返回全零 VO），已移除原写死为 0 的「流量统计」卡片；订阅管理列表 `SubscriptionVO.metrics` join 订阅累计下行消息与流量。

查询端对本节点使用内存实时累计与 1s 速率替代最近一次 COLD flush 快照（`overview` 与 `clientDetail` / `clients` 均如此），消除 5s 落盘周期内的速率滞后；客户端内存维度 TTL 淘汰后仍回退读取持久化快照，不丢历史累计。

### 25.5 边界与运维

- COLD 区默认 128MB（retain/will/offlineMsg/scheduleTask 共用，持久化 + FSYNC，90% 驱逐阈值）；持久化 Region 达到阈值淘汰的是内存页而非删除数据，累计不丢，但会放大 IO。按软上限估算统计条目约 22~38MB，必要时调大 `ignite.cold.maxSize`。
- 累计跨重启保留；速率与趋势重启后从零重新采集。节点异常崩溃最多丢失一个 flush 周期（默认 5s）。
- `MessageMetricsCollector.start()` 启动时从 COLD 区扫描本节点的 `node:` / `client:` / `sub:` 快照，以累计值填充本地 `MetricsCounter` 基线（同时写入 `lastTick`/`lastFlush`，速率归零），保证查询端用内存实时快照替代持久化快照时不会抹掉本节点重启前的历史累计，且后续 delta flush 只写重启后的增量、不重复累加。超软上限时按累计消息数降序优先加载。
- 重置累计会不可逆清除 COLD 区统计数据，不影响 retain/will/offlineMsg/scheduleTask。

## 26. 下行 QoS 降级与 packetId 隔离

### 26.1 缺陷与修复

重叠订阅（如 `a/#` 与 `a/+/b` 同时命中）下，发布 QoS 2 时只有先匹配到的订阅收到消息且 QoS 被错误放大为 2；发布 QoS 0/1 时正常。根因与修复：

1. `MessageDispatcher.send()` 原先只在 `qos > 0 && mqtt5` 分支写回 `MessageHeader.QOS` 与 `msgId`，导致 `min(pubQos, subQos) == 0` 时仍携带发布 QoS 与发布者 packetId；MQTT 3.1.1 分支更是完全未写回。现改为：**无条件写回实际投递 QoS**，仅 `qos > 0` 时分配新 `messageId` 并 `cacheOutboundMsg`，`qos == 0` 时 `msgId` 清零；MQTT5 出站配额在写回前 acquire，配额不足入队等待时不污染原件。
2. `Message.copy()` 原先只复制 `headers`/`properties` 引用，现改为深拷贝两个 Map，隔离各订阅在 QoS、packetId、SubscriptionIdentifier、消息过期时间上的修改；`handleRoute()` 仅在 `subscriptions.size() > 1` 时为每个本地投递预拷贝，单订阅直接复用原消息；`pushRetainMessages()` 逐条 `retain.copy()` 避免保留消息推送互相污染；跨节点 unicast 传原消息走序列化；`LocalSessionStore.cacheInboundMsg()` 存副本以隔离 QoS 2 在途消息。
3. `MessageDispatcher.write()` 的出站配额 release 条件由 `subscription.getQos() > 0` 改为实际投递 QoS `> 0`，避免「高订阅 QoS + 低发布 QoS」场景下 acquire/release 不配对。

### 26.2 回归验证

已按 MQTT 3.1.1 / 5.0 × 发布 QoS 0/1/2 × 两个重叠订阅（`a/#`、`a/+/b`）QoS 0/1/2 共 54 组矩阵，以及单订阅降级、`Message.copy()` 深拷贝隔离、保留消息多订阅推送隔离 3 组用例完成验证：下发 QoS 均等于 `min(pubQos, subQos)`，QoS 0 不携带 packetId，QoS > 0 的 packetId 唯一且不同于发布者，入站原件不被改写；`mvn package -DskipTests` 通过。回归测试代码与测试依赖已按需移除。

## 27. 过期客户端会话清理

### 27.1 状态判定与约束

`ExpiredSessionCleanupService`（core 层，零 Spring）提供 `resolveExpireTime` / `resolveStatus` / `isExpired` 静态工具，控制台客户端列表与删除接口共用同一口径：`ONLINE`、`OFFLINE`（未到 `expireTime`）、`EXPIRED`（`cleanStart=true` 且离线、或 `OFFLINE` 且已过期、或 `NEVER_CONNECTED` 等其余状态）。

- `DELETE /jmqtt-api/clients/{clientId}`：仅超级用户可调用，可删除**任意状态**客户端；在线客户端先发送断连请求，再无条件删除会话（详见 §28.4）。
- `POST /jmqtt-api/clients/clean-expired`：仅超级用户可调用，扫描全集群 `sessionCache` 清理所有已过期客户端，返回 `{deleted, clientIds}`。

### 27.2 原子删除与清理范围

删除采用静态顶层 `ExpiredSessionRemoveProcessor`（`CacheEntryProcessor`，不用 lambda 避免 `SerializedLambda` 反序列化失败）在主键节点原子判定并 `entry.remove()`，避免 `cache.remove(key, value)` 依赖 `SessionState.equals` 的问题，也防止并发重连时误删新会话。条件删除成功后清理残留：

- 订阅缓存 + 双索引 + 本节点本地订阅树（订阅缓存删除由 CQ 同步各节点本地订阅树）；
- 离线消息缓存、遗嘱缓存（仅 `clearWillMessage`，**不调用 `clearWillAndWillRetain`**，避免误删客户端发布的 retain 消息）；
- 本节点内存态 `sessionCache`、inbound/outbound/outboundSec 在途缓存、`ReceiveMaximumManager` 入/出站配额、`SESSION`/`WILL` 定时任务；
- **客户端消息/流量统计**（客户端维度 `client:{brokerId}:{clientId}` 与订阅维度 `sub:{brokerId}:{clientId}:*`）：跨所有节点清 COLD 持久化快照与内存计数器，并广播同步（详见 §28.5）；**节点/集群累计保留**，代表 broker 实际吞吐的历史统计，不因会话删除回改。

单项清理失败仅告警降级，不阻塞其余步骤。前端 `ClientManagement.tsx` 在操作栏增加「删除客户端」按钮（所有状态均可用、仅超管可操作），顶部增加「一键清理过期客户端」按钮，均带二次确认，完成后自动刷新列表并提示清理数量。

## 28. Broker 重启会话自愈与任意状态客户端删除

### 28.1 虚假在线根因

`sessionCache` 位于持久化的 HOT 区（`BrokerConfig.IgniteRegionConfig.hot.persistenceEnabled=true`），`SessionState.ONLINE` 会随 Ignite 落盘。停机时 `NettyServer.stop()` 仅 `shutdownGracefully()` 且随即 `nettyEventExecutor.stop()` 中断事件轮询线程，未等待 channelInactive → `offlineSession` 落盘 OFFLINE；异常退出/kill -9 更直接。单节点整体重启或同名节点重启不触发 `EVT_NODE_LEFT`，`SessionClusterStore.cleanupSessionsOfNode()` 不会执行；而 `resolveStatus()` 只看 `state == ONLINE`，导致重启后控制台仍显示虚假在线、断开失败、过期清理无法命中。

### 28.2 启动期自愈（P0-1）

`JmqttBroker.startup()` 在 `JmqttCluster.start()` 之后、`NettyServer.start()` 之前调用 `SessionStartupRecovery.recover(startupTime)`（`startupTime` 为本次进程启动时刻）：

1. 无 filter `ScanQuery` 扫描全量 `sessionCache`，筛出三类候选：本节点残留 ONLINE（`brokerId` 为本节点且 `onlineTime < startupTime`）、`brokerId` 不在 `aliveBrokerIds()` 中的孤儿会话、已过期 OFFLINE 会话；**其他存活节点名下的 ONLINE 视为真实连接，不动**。
2. 每个候选通过静态顶层 `StartupSessionFixProcessor`（`CacheEntryProcessor`，禁用 lambda）在主键节点原子判定并重检条件，避免覆盖启动后刚重连的新会话：
   - 孤儿 / 已过期 / `cleanStart=true` → `entry.remove()`，随后 `ExpiredSessionCleanupService.cleanupResidualState()` 清理订阅、离线消息、遗嘱、本地内存态与定时任务；
   - 本节点残留 `cleanStart=false` ONLINE → 置 `OFFLINE`、`offlineTime=now`、`expireTime=now + timeoutSec*1000`（优先 `SESSION_EXPIRY_INTERVAL`，缺省 `defaultSessionTimeout`），保留持久订阅与离线消息，仅 `cleanupLocalRuntimeState()` 清理本节点内存态。
3. 缓存读写全部 try-catch 降级；所有 Ignite 反序列化相关类均为普通 POJO / 静态顶层 Processor。

### 28.3 状态判定加固与优雅关闭（P0-2 / P0-3）

- `ExpiredSessionCleanupService.resolveStatus()`：ONLINE 分支增加 `isBrokerAlive(brokerId)` 校验，所属节点已离开拓扑直接判 `EXPIRED`（集群不可用时保守返回 true，避免误判）。`ClusterInspectionService.aggregate()` 的在线连接数与 `ClusterBlacklistStore.kickBlockedSessions()` 的跨节点踢在线采用同一口径，杜绝残留 ONLINE 污染统计与误踢。
- `NettyServer.stop()`：先遍历 `ClientManager` 主动 `close()` 所有活跃 channel 并 `await(500ms)`，再等待 `ClientManager.isEmpty() && nettyEventExecutor.isEmpty()`（最长 3s，`LockSupport.parkNanos` 轮询），确保 `offlineSession` 把 OFFLINE 状态写入 Ignite 后才停事件线程与 EventLoop；随后 `JmqttBroker.shutdown()` 再关闭集群。

### 28.4 任意状态客户端删除（先断连后清理）

`DELETE /jmqtt-api/clients/{clientId}` 放开 `EXPIRED` 限制：在线时先 `ClientDisconnectUtil.disconnect(clientId, brokerId)` 下发断连（MQTT 5 为 DISCONNECT 0x98，3.x 直接关闭；跨节点走集群单播），无论断连回执是否成功都继续 `ExpiredSessionCleanupService.deleteClientForce()`（静态顶层 `ForceSessionRemoveProcessor` 无条件原子删除）。为防止异步断连回调把已删会话写回，`DefaultChannelEventListener.offlineSession()` 开头检测 `JmqttCluster.getSession(clientId) == null` 则直接跳过。返回 `{deleted, clientId, disconnected}`。前端所有状态均可点击删除，在线时弹窗提示先断连再清理并延迟 300ms 刷新列表。

### 28.5 删除客户端时同步清理消息/流量统计

`ExpiredSessionCleanupService.cleanupResidualState()` 在清理订阅前调用 `MessageMetricsCollector.deleteClientMetrics(clientId)`，因此单客户端删除、`POST /clients/clean-expired` 一键清理与启动期自愈删除均同步清理统计：

1. 先从订阅缓存收集该 clientId 的 topic 集合，再从 `jmqtt-metrics` 全量扫描并删除所有节点下精确匹配 `client:{brokerId}:{clientId}` 与 `sub:{brokerId}:{clientId}:{topic}` 的 COLD 快照。
2. 清本节点内存 `clients` / `subscriptions` 中的 `TrackedCounter`，并把被删实例加入 `deletedCounters` 墓碑集合；`submitFlush` 与 `flushNowSync` 在写 COLD 前检查墓碑，命中即跳过并移除，防止在途异步 flush 把旧累计回写，同时不影响客户端重连后创建新计数器。
3. 通过 `jmqtt-metrics-delete-client` 主题广播 `{clientId, topics}` JSON，各节点 `localListen` 精确清本地内存计数器（禁用 lambda/record 参与集群序列化）。
4. **节点/集群累计（`node:{brokerId}`）保留**，代表 broker 实际吞吐历史，不因客户端会话删除回改；客户端详情页在统计删除后返回全零 VO。

## 29. 数据桥接（core 事件扩展点 + starter 驱动管理）

### 29.1 分层与扩展点

`jmqtt-core` 零 Spring、零第三方驱动依赖，仅暴露纯 Java 接口（`com.jmqtt.core.mqtt.bridge`）：

- `BrokerEventListener`：默认方法 `onPublish` / `onSubscribe` / `onUnsubscribe` / `onClientConnect` / `onClientDisconnect`，后续可扩展订阅/取消订阅等监听。
- `BrokerEventRegistry` / `DefaultBrokerEventRegistry`：starter 主动 `register()`，core 按序分发并隔离单监听器异常。
- `BrokerPublishApi` / `DefaultBrokerPublishApi`：`publishFromBridge(BridgePublishRequest)` 供 Source 反向注入。
- `PublishEvent` / `SubscribeEvent` / `UnsubscribeEvent` / `ClientEvent` / `BridgePublishRequest`：均为普通 POJO（禁止 record 参与 Ignite 序列化），`PublishEvent` 构造时拷贝 payload，`originBridgeId` 非空用于防环。

实例挂在 `JmqttBroker`，由 `JmqttContext.getEventRegistry()` / `getPublishApi()` 获取。

### 29.2 触发与注入链路

- **Sink 触发点**：`Mqtt_3_4_message.dispatcherMessage()`（ACL 通过、QoS2 去重之后、`MessageDispatcher.accept()` 之前），每个发布仅触发一次；延迟消息在 `TimerUtil` 的 `DELAY_PUB` handler 通过 ACL 后触发。绝不能挂在 `MessageDispatcher.send()`，否则每个订阅者都会触发一次导致重复转发。
- **Sink 跨节点投递**：core 的 `DefaultBrokerEventRegistry.firePublish()` 只在本地 JVM 分发，因此 `BridgeManager` 在 `syncRuntimes()` 维护全节点可见的 SINK 路由表 `sinkRoutes`（`bridgeId -> {ownerBrokerId, SINK 规则列表}`），`onPublish()` 先用 `TopicFilterUtil.isMatch` 预过滤 topic，再按 owner 分流：本节点是 owner 则直接交给本地 driver；否则用普通 POJO `BridgePublishRecord`（含 `bridgeId`/`hops`，可变 `HashMap` 属性）通过 `ignite.message(ignite.cluster().forNode(target)).send(PUBLISH_TOPIC, rec)` 按 `consistentId` 定向单播给 owner。owner 侧 `IgniteBiPredicate` 监听器 `apply()` 直接投递本地 driver 不再广播；owner 切换窗口最多转发 `MAX_FORWARD_HOPS=2` 跳。客户端无论连到哪个节点都能被 Sink 捕获且只转发一次，避免全节点广播带来的 N 倍序列化成本。
- **Source 注入点**：`DefaultBrokerPublishApi.publishFromBridge()` 依次执行发布 ACL（`publishVerify("bridge:{bridgeId}", null, topic)`）→ `retainAvailable` 校验 → `MessageMetricsCollector.recordInbound()` → `messageStore.retainHandle()` → `firePublish()`（带 `originBridgeId`）→ `messageDispatcher.accept()`，复用现有订阅树/集群单播分发全集群，并计入消息与流量统计。
- **防环**：`MessageHeader.BRIDGE_ORIGIN` + `PublishEvent.originBridgeId`，`AbstractBridgeDriver.onPublish()` 跳过所有桥接来源消息，杜绝 A↔B 无限循环。

### 29.3 方向与能力矩阵

| 类型 | SINK | SOURCE | 本期实现 |
|---|---|---|---|
| Kafka、RabbitMQ、RocketMQ、MQTT、WebSocket | ✅ | ✅ | Kafka、RabbitMQ 双向 |
| MySQL、PostgreSQL、Redis | ✅ | ❌ | PostgreSQL、MySQL 仅 Sink |

**方向在规则层选择，不在桥接器层选择**：`BridgeDefinition` 无 `direction` 字段，`BridgeRule.direction` 为 `SINK`/`SOURCE`（默认 `SINK` 兼容旧缓存）；一个桥接器可同时配置 SINK 与 SOURCE 规则，例如 Kafka 桥接器同时把集群消息转发到 Kafka 并消费另一个 Kafka topic 注入 Broker。添加/编辑规则时前后端双重校验「类型-方向」合法性，未实现类型在页面置灰标注「待实现」。

### 29.4 配置持久化与 owner 单点执行

- `jmqtt-bridge`（`BridgeDefinition`）与 `jmqtt-bridge-rule`（`BridgeRule`）：WARM 区、`PARTITIONED + backups=1`、`ATOMIC`、`SYNC`、开启统计；ScanQuery 无 filter + Java 侧过滤，owner 抢占使用静态顶层 `ClaimOwnerProcessor`，避免 `SerializedLambda`。
- `BridgeManager`（starter `@Component`）2s 周期巡检：按集群存活节点排序后对 `bridgeId.hashCode()` 取模确定 owner，仅目标节点通过 `BridgeStore.claimOwner()` 原子抢占；节点离开后自动接管，**页面不暴露节点选择**，仅只读展示执行节点。只有 owner 节点启停驱动，避免 Sink 转发 N 份或 Source 重复消费 N 次。
- `AbstractBridgeDriver` 提供有界队列、虚拟线程 worker、指数退避重试、熔断与成功/失败/重试/丢弃指标；按启用规则的 `direction` 决定是否启动 Sink worker，`onPublish()` 仅匹配 `SINK` 规则；`BridgeManager.onPublish()` 依据 `sinkRoutes` 分发给对应 owner 的运行时。无可用规则时状态为 `NO_RULES`。
- `KafkaBridgeDriver` 按规则集合同时初始化 producer（存在 SINK 规则时）与 consumer（存在 SOURCE 规则时并订阅其 topicFilter），支持 SASL/SSL、Sink 自定义 headers、Source 手动提交位点且 `consumeLoop()` 仅处理 `SOURCE` 规则；`RabbitmqBridgeDriver` 双向支持：Sink 以规则 `targetTopic` 为 routingKey 发布到配置级 exchange（空则 default exchange），携带 `jmqtt_topic`/`jmqtt_client_id`/`jmqtt_qos`/`jmqtt_retain` 消息头并等待 publisher confirms；Source 若配置 `sourceQueue` 则直接消费该队列，否则按规则自动声明 exchange、durable 队列 `jmqtt-bridge-{bridgeId}-{ruleId}` 并以 topicFilter（MQTT `+` 转 AMQP `*`）绑定，手动 ack 仅在成功注入 Broker 后确认。
- `AbstractJdbcBridgeDriver` 为 JDBC Sink 公共骨架（轻量连接池、参数化默认 INSERT、自定义 SQL 模板 `${topic}/${clientId}/${qos}/${retain}/${payload}/${timestamp}` 与连通性测试），`PostgresBridgeDriver` 与 `MysqlBridgeDriver` 仅提供驱动类名、默认端口与 JDBC URL 构造；MySQL 可选 `useSSL`（下拉选 false/true）、`serverTimezone`（默认 `Asia/Shanghai`）与 `maxPoolSize`。
- 规则变更重建 Kafka consumer 时必须先 `wakeup()` + `interrupt()` + `join()` 等待旧消费线程退出，再 `close()` 发送 LeaveGroup 释放分区，否则新旧 consumer 会在同一消费组并存、旧 consumer 携带旧规则快照继续占用分区导致 QoS 等配置更新不生效；`client.id` 带实例唯一后缀便于区分。`BridgeManager.fingerprint()` 纳入规则全部关键字段（qos/retain/topic 表达式等），确保任何规则变更都会触发驱动重建。
- `TopicExpressionResolver` 为白名单模板解析器（禁用 SpEL/RCE）：支持 `${topic}`、`${clientId}`、`${qos}`、`${timestamp}`、`${payload.xxx}`、`| default('x')`、`| date('yyyy/MM/dd')`，解析失败回退 `defaultTargetTopic`。

### 29.5 REST API 与页面

`/jmqtt-api/bridges` 提供 capabilities、CRUD、`PATCH /{id}/enabled`、`POST /{id}/test`、`GET /{id}/metrics`、rules CRUD、`POST /topic-preview`；写操作仅超管。凭证明文回显，配有显示/隐藏切换按钮（沿用外部 HTTP 认证页面口径）。前端 `DataBridge.tsx` 删除全部 mock 数据，接入真实接口与 10s 自动刷新：桥接器表单只配置名称/类型/连接参数，卡片按规则汇总展示 SINK/SOURCE 数量，规则弹窗选择方向（按类型能力矩阵置灰不支持方向）并按方向切换表单字段。

### 29.6 依赖

`jmqtt-springboot-starter/pom.xml` 新增 `org.apache.kafka:kafka-clients:3.9.1`、`com.rabbitmq:amqp-client:5.21.0`、`org.postgresql:postgresql:42.7.5` 与 `com.mysql:mysql-connector-j:8.2.0`；`jmqtt-core` 无新增第三方依赖。
