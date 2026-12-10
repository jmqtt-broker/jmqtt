# JMQTT 架构设计文档

> 版本：v1.4 | 最后更新：2026-12-02

## 1. 系统定位

**JMQTT** 是一个去中心化分布式 MQTT Broker，采用 Java 21 + Netty + Hazelcast 构建。

- **协议支持**：MQTT 3.1、MQTT 3.1.1、MQTT 5.0 三版本统一接入，按协议等级分流处理
- **传输层**：TCP / WebSocket / SSL-TCP / SSL-WebSocket / **QUIC**（RFC 9220，基于 Netty quiche，强制 TLS 1.3），五端口独立监听
- **集群模式**：基于 Hazelcast，支持多节点消息转发、会话同步（Session 通过 IMap EntryListener 自动跨节点传播，无需手动 broadcast）
- **持久化**：内置 H2 文件数据库（MyBatis-Plus），会话/消息/订阅可持久化；每个节点独立 H2，集群 EntryListener 保证各节点 session 数据一致性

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
│   在线客户端      │ │    离线消息      │ │   集群转发        │
│  直接发送         │ │  H2 持久化       │ │  Hazelcast Queue │
└──────────────────┘ └──────────────────┘ └──────────────────┘
```

---

## 3. 模块职责

### 3.1 模块依赖关系

```
jmqtt-core (唯一子模块)
├── cluster/         ← Hazelcast 集群通信 (依赖 mqtt 包的 DTO)
├── common/          ← 通用常量、线程工厂、CacheHelper
├── config/          ← YAML 配置加载
├── exception/       ← 自定义异常
├── netty/           ← 网络层 (TCP/WS/SSL)
│   ├── session/     ← ClientSession, ClientManager
│   ├── coder/       ← WebSocket 编解码
│   ├── config/      ← NettyConfig, TLS
│   ├── event/       ← ChannelEvent 事件模型
│   └── helper/      ← ChannelUtil, ChannelHelper
└── mqtt/            ← ⭐ 核心协议层
    ├── auth/        ← JmqttAuth 接口 + SCRAM 子模块（scram/）
    ├── config/      ← BrokerConfig
    ├── control/     ← 报文处理 Ctrl 组
    │   ├── handler/     ← 版本差异化 Handler
    │   ├── dispatcher/  ← MessageDispatcher
    │   └── resend/      ← 重连补发服务
    ├── helper/      ← Reason, MessageUtil, ReceiveMaximumManager
    ├── model/       ← Message, Subscription, SubscriptionOption
    ├── store/       ← 存储层
    │   └── persist/     ← MyBatis-Plus 持久化
    ├── subscribe/   ← 主题树匹配
    └── timer/       ← 定时调度（Netty 时间轮）
```

**依赖方向**：`netty → mqtt ← cluster`，三层通过 `JmqttContext` 静态上下文桥接。

### 3.2 核心类职责表

| 类 | 职责 | 生命周期 |
|----|------|----------|
| `JmqttBroker` | 总启动器，持有所有组件引用 | 单例（main 启动，shutdown 关闭） |
| `JmqttContext` | 静态上下文门面，持有 broker/config/store/dispatcher 等全局引用 | 单例（与 Broker 同生命周期） |
| `NettyServer` | 五端口 Netty 服务启动（TCP/WS/SSL-TCP/SSL-WS/QUIC） | 单例 |
| `QuicServer` | QUIC 传输层独立服务器（UDP DatagramChannel + quiche） | 单例（NettyServer 内部持有） |
| `BaseCtrl` | MQTT 报文处理基类，按版本分发 handler | 10 个实例（每种报文类型一个） |
| `MessageDispatcher` | 异步批量消息分发器 | 单例 |
| `RetainDispatcher` | 保留消息异步处理器（双队列：存储/广播 + 查询下发，各自独立线程） | 单例（静态） |
| `ReceiveMaximumManager` | MQTT 5 出站/入站配额管理 | 静态方法调用，内部按 clientId 维护 Quota |
| `DefaultSubscriptionTreeMatcher` | 主题树订阅匹配 | 单例 |
| `LocalSessionStore` | 会话/订阅/QoS 消息缓存（内存 + H2） | 单例 |
| `LocalMessageStore` | 遗嘱/保留消息（异步批量 H2 持久化） | 单例 |
| `ScheduleTaskScheduler` | 定时任务调度器（HashedWheelTimer + **异步批量 flush 持久化**，take + drainTo + poll 两阶段批量 + `DB.batchOperate`） | 单例 |
| `TopicAliasManager` | TopicAlias 双向映射（上行 Client→Broker + 下行 Broker→Client，各自独立 Map + 轮询分配） | 静态工具类 |
| `JmqttCluster` | Hazelcast 集群管理 | 静态工具类 |
| `ClusterMessageDispatcher` | 集群消息收发 | 单例 |
| `RetainBatchMessageHandler` | 集群 RETAIN_BATCH 事件处理器 | 单例（Dispatcher 注册） |

---

## 4. 启动流程

```
main()
  │
  ▼
JmqttBroker.start()
  │
  ├── 1. 加载 jmqtt.yml → JmqttConfig (broker + netty + cluster)
  │
  ├── 2. 初始化 Store
  │      ├── LocalDB.startDB()  ← H2 数据库启动，加载 sql/jmqtt_local.sql
  │      ├── LocalSessionStore  ← 内存缓存初始化
  │      └── LocalMessageStore  ← 遗嘱/保留消息缓存
  │
  ├── 3. 初始化主题匹配器
  │      └── DefaultSubscriptionTreeMatcher ← 空树
  │
  ├── 4. 初始化认证
  │      └── DefaultJmqttAuth ← 用户名密码认证 + SCRAM-SHA-1/256/512 增强认证（见 §17）
  │
  ├── 5. 初始化消息分发器
  │      └── MessageDispatcher ← LinkedBlockingQueue + VirtualThread Executor
  │
  ├── 6. 初始化定时任务
  │      └── TimerUtil.start() → ScheduleTaskScheduler.start() → reload()
  │
  ├── 7. 初始化集群（可选）
  │      └── JmqttCluster.start() → Hazelcast.newHazelcastInstance()
  │
  ├── 8. 注册 Ctrl
  │      └── 10 个 BaseCtrl 子类 → JmqttContext.registerCtrl(MqttMessageType, ctrl)
  │
  └── 9. 启动 Netty 服务
         └── NettyServer.start() → TCP(1883) / WS(1884) / SSL(8883) / SSL-WS(8884) / QUIC(14567, 可选)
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

- **底层**：Netty `HashedWheelTimer`（tick=150ms, wheelSize=512）
- **持久化**：schedule_task 表（timerId 主键，expireAt 过期时间，data 业务数据，cycle 周期标志）
- **任务恢复**：Broker 启动时从 DB 加载未过期任务重新入时间轮
- **异步批量 flush**：新增独立 flush 线程（take + drainTo + poll 两阶段批量 + `DB.batchOperate`），`create()` 立即注册时间轮 + offer flush 队列，flush 线程异步批量落盘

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

### 7.4 ScheduleTaskScheduler 异步批量 flush

| 参数 | 值 | 说明 |
|------|-----|------|
| `FLUSH_BATCH_SIZE` | 100 | 单批批量大小 |
| `FLUSH_QUEUE_CAPACITY` | 16384 | 缓冲队列容量 |
| `FLUSH_BATCH_WINDOW_MS` | 10ms | 第二批等待窗口 |
| 降级 | `offer()` 失败 → 同步 `storage.save()` | 保证任务不丢失 |
| 自愈 | catch-all + 自动重启 flushThread | 同 LocalSessionStore flush 模式 |
| 优雅关闭 | `stop()` → interrupt flushThread → drain 残留 → 最后一次 `flushBatch` | `stop()` 阻塞直到 flush 完成 |

**核心流程**：`create()` → 构造 ScheduleTask → `scheduler.schedule()` 立即注册时间轮（微秒级，内存操作） → `flushQueue.offer(task)`。这样时间轮到点能正常 dispatch，DB flush 不影响定时器精度；重启时 `reload()` 从 DB 补回。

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
| `maxDelayPubConcurrency` | `65535` | 最大并发延迟消息数（`AtomicInteger` CAS 双检查），超过直接丢弃 |

#### 7.5.3 并发控制

```
CAS 双检查模式：
① get() 粗筛 ≥ max → 丢弃
② incrementAndGet() 原子获取
   - 成功 < max → 创建任务（DELAY_PUB handler 执行时 decrement 释放）
   - 成功 ≥ max → decrement 回滚 + 丢弃
```

#### 7.5.4 QoS 回复流程

延迟消息**不走入口拦截**，而是在 **QoS 回复完成后**才判断延迟：

```
QoS 0: PUBLISH → handlePostAck → 判断延迟
QoS 1: PUBLISH → PUBACK → handlePostAck → 判断延迟
QoS 2: PUBLISH → cache + PUBREC → PUBREL → PUBCOMP → handlePostAck → 判断延迟
```

这样无论客户端发什么 QoS 的延迟消息，都能拿到完整协议回复，Broker 在回复确认后才决定创建定时器还是直接分发。

### 7.6 表结构

```sql
CREATE TABLE schedule_task (
    timer_id   VARCHAR(255) PRIMARY KEY,
    type       VARCHAR(32) NOT NULL,       -- TimerType.name()
    expire_at  BIGINT NOT NULL,            -- 过期时间戳（秒）
    expire     BIGINT NOT NULL,            -- 过期间隔（秒），用于周期任务
    data       TEXT,                        -- 业务数据（JSON 或纯字符串）
    cycle      TINYINT DEFAULT 0,           -- 0=一次性, 1=周期
    exec       TINYINT DEFAULT 0            -- reload 时已过期任务处理: 0=丢弃, 1=立即执行
);
```

---

## 8. 集群模块

### 8.1 架构

```
┌───────────────────────┐     Hazelcast Queue      ┌───────────────────────┐
│       Node A           │◄──────────────────────► │       Node B           │
│  ┌─────────────────┐  │   ClusterMessage 收发    │  ┌─────────────────┐  │
│  │ ClusterMessage  │  │                          │  │ ClusterMessage  │  │
│  │  Dispatcher     │  │                          │  │  Dispatcher     │  │
│  └────────┬────────┘  │                          │  └────────┬────────┘  │
│           │            │                          │           │            │
│  ┌────────┴────────┐  │                          │  ┌────────┴────────┐  │
│  │  MessageHandler │  │  Publish / Retain        │  │  MessageHandler │  │
│  │  RetainHandler  │  │  (共 2 个)               │  │  RetainHandler  │  │
│  └─────────────────┘  │                          │  └─────────────────┘  │
│                        │                          │                        │
│  ┌────────────────────┴────────────────────┐    │  ┌────────────────────┴────────────────────┐
│  │           Hazelcast IMap (4 张表)         │◄──┼──┤           Hazelcast IMap (4 张表)         │
│  │                                          │    │  │                                          │
│  │  sessionMap           key=clientId       │    │  │  sessionMap           key=clientId       │
│  │  subscriptionMap      key=clientId:topic │    │  │  subscriptionMap      key=clientId:topic │
│  │  subscriptionIndexMap key=clientId       │    │  │  subscriptionIndexMap key=clientId       │
│  │  subscriptionBrokerIndexMap key=brokerId │    │  │  subscriptionBrokerIndexMap key=brokerId │
│  │                                          │    │  │                                          │
│  │  EntryListener × 2 (Session + Sub)       │    │  │  EntryListener × 2 (Session + Sub)       │
│  └────────────────────┬────────────────────┘    │  └────────────────────┬────────────────────┘
│           │ put/remove                            │           │ put/remove
│  ┌────────┴────────┐                             │  ┌────────┴────────┐
│  │  SessionEntry   │  自动跨节点事件              │  │  SubscriptionEntry│
│  │  SubscriptionEntry│──(Hazelcast 分发)──────────┤─►│  Listener       │
│  │  Listener       │                             │  └────────┬────────┘
│  └────────┬────────┘                             │           │
│           │                                      │           │
│           ▼                                      │           ▼
│  本地 H2 (3 个独立 flush 线程 + batchOperate)    │  本地 H2 (3 个独立 flush 线程 + batchOperate)
└──────────────────────────────────────────────────┘  └──────────────────────────────────────────────────┘
```

**核心同步机制**：Session 和 Subscription 均通过 IMap EntryListener 自动跨节点同步，完全废弃手动 Topic 广播。Subscription 通过 2 张冗余索引 Map 实现 O(1) 聚合查询和 O(1) 成员清理。详见 §8.5 ~ §8.7。

### 8.2 消息类型（ClusterMessage.EventType）

| 类型 | 数据 Record | 说明 |
|------|------------|------|
| PUBLISH | ClusterMessageRecord | 跨节点 PUBLISH |
| ~~SUBSCRIBE~~ | ~~ClusterMessageRecord~~ | ⚠️ **已废弃**，由 `jmqtt-subscription` IMap EntryListener 替代 |
| ~~UNSUBSCRIBE~~ | ~~ClusterMessageRecord~~ | ⚠️ **已废弃**，由 `jmqtt-subscription` IMap EntryListener 替代 |
| SESSION_CONNECT | ~~ClusterSessionRecord~~ | ⚠️ **已废弃**，由 IMap EntryListener 替代 |
| SESSION_DISCONNECT | ~~ClusterSessionRecord~~ | ⚠️ **已废弃**，由 IMap EntryListener 替代 |
| RETAIN | RetainMessageRecord | 保留消息跨节点单条同步（降级兜底） |
| **RETAIN_BATCH** | **List\<RetainMessageRecord\>** | **保留消息跨节点批量同步（主路径，1 次 ITopic.publish 携带整个批次）** |

### 8.3 Handler 注册表

每个 Node 启动时向 ClusterMessageDispatcher 注册 **3 个** Handler（Session 和 Subscription 均已由 IMap EntryListener 接管）：
- `PublishMessageHandler`
- `RetainMessageHandler`（单条兜底）
- `RetainBatchMessageHandler`（主路径，批量处理 `List<RetainMessageRecord>`）

### 8.4 Unicast 消费线程批量设计

#### 8.4.1 整体结构

```java
private final ExecutorService clusterMessageExecutor = Executors.newSingleThreadExecutor();
private volatile Thread pollThread;
```

- **pollThread**（虚拟线程）：负责从 Hazelcast `IQueue` 拉取 + 聚合批次
- **clusterMessageExecutor**（单线程）：负责执行批次内的 Handler，**保证同一节点 unicast 消息严格顺序**

> ⚠️ 必须单线程执行器，不能用 `newVirtualThreadPerTaskExecutor()`
> 因为第一批/第二批是独立 submit，无界虚拟线程池可能导致乱序（MQTT 集群控制消息有顺序依赖）

#### 8.4.2 核心流程（take + drainTo + poll(1s) 分裂批）

```
loop（pollThread）:
  ① unicastQueue.take()
     阻塞拿第一条，0 延迟启动，保证不丢消息

  ② firstBatch.add(msg) + drainTo(15)
     非阻塞捞队列已积压的，0 延迟
     → firstBatch 最终 size：1~16

  ③ submit(firstBatch) → clusterMessageExecutor
     ✅ 第一批消息**立即提交处理**（0 延迟）
     ⚠️ poll(1s) 在 submit 之后，完全不影响第一批！

  ④ unicastQueue.poll(1000, MILLISECONDS)
     带超时阻塞，触发第二批的"窗口"
     - 队列还有消息？立即返回（0 延迟触发第二批）
     - 队列空了？最多等 1s，有消息就触发，没就返回 null

  ⑤ 第二批处理：
     batch.add(next) + for 循环无参 poll() 捞剩余
     → submit(batch) → clusterMessageExecutor
     ⚠️ 第二批的 poll() 是无参非阻塞的，队空立即返回 null，不会卡死

  → 回到 ①（take）
```

#### 8.4.3 三负载场景表现

| 场景 | 延迟表现 | 批量行为 |
|------|----------|----------|
| **高负载**（队列积压 ≥16 条） | ✅ 0ms | take+drainTo 拿满 16 → poll(1s) 立即返回 → 第二批捞满 → 循环直到队列空，**瞬间拆多批满 16** |
| **中负载**（每秒均匀 5-10 条） | ✅ ≤1s（自然触发） | take 拿第一条 → drainTo 捞 0 → poll(1s) 窗口内陆续到达的消息自然触发第二批，聚合 5~16 条 |
| **低负载**（每秒仅 1 条） | ✅ 0ms（实际消息无延迟） | take 拿 1 条 → submit → poll(1s) 超时空转 → 循环回到 take。**1s 空转是消费者等待，不是消息延迟**（本来就没新消息要处理） |

#### 8.4.4 设计巧思

poll(1s) 放在**第一批 submit 之后**，这个位置是整个方案的核心：

| poll 位置 | 效果 |
|-----------|------|
| 在 take 之前 | ❌ 消息到了先等 poll 超时，硬延迟 |
| **submit 之后（本方案）** | ✅ 第一批 0 延迟处理；poll 窗口在第一批处理的同时去等第二批触发 |
| poll 无超时 | ❌ 队列空了跳过第二批，失去聚合能力 |
| **poll(1s) 带超时（本方案）** | ✅ 有消息立即返回（0 延迟触发）；没消息最多等 1s 就放弃（空转不影响） |

#### 8.4.5 已修复的 Bug 清单

| Bug | 位置 | 修复 |
|-----|------|------|
| forEach 内错误引用外层 `msg` 变量，导致所有消息用同一个 msg 处理 | 原 L79-82, L95-98 | 改为 lambda 参数 `m` |
| handler 为 null 时 NPE | 原 L80, L96 | 加 `if (handler != null)` 判断 |
| `catch(Throwable) → break` 导致整个消费者永久退出 | 原 L108-110 | 改为 `catch(Exception)` + `log.warn` + continue |
| 执行器无界导致消息乱序 | 原 `newVirtualThreadPerTaskExecutor()` | 改为 `newSingleThreadExecutor()` |
| stop() 未关闭线程池、未 interrupt poll 线程 | 原 stop() | 补全优雅关闭顺序 |

#### 8.4.6 魔法数字

| 常量 | 值 | 说明 |
|------|-----|------|
| BATCH_SIZE | 16 | 单批次最大消息数，平衡 batching 收益和内存占用 |
| NEXT_BATCH_WAIT_MS | 1000 | 第二批触发窗口，中负载聚合用。1s 是经过验证的合理值——MQTT 集群消息对 1s 以内的延迟完全不敏感 |

#### 8.4.7 Shutdown 顺序

```
stop() 执行顺序:
  1. interrupt pollThread      ← 先停拉取，避免继续 submit
  2. remove broadcast listener  ← 移除广播监听，避免重复处理
  3. executor.shutdown() + awaitTermination(5s)  ← 等已提交的批次处理完
  4. handlers.clear()          ← 最后清 handler，避免竞态
  5. unicastQueue.destroy()    ← 销毁分布式队列（try-catch 兜底）
```

### 8.5 Session EntryListener 跨节点同步

#### 8.5.1 设计动机

| 问题 | 旧方案（手动 broadcast） | 新方案（IMap EntryListener） |
|------|------------------------|------------------------------|
| 3 节点 2000 client 重连风暴 | 2000 Topic 消息 × 2 节点 × VT 处理 = 4000 VT | Hazelcast 自动分发 EntryEvent，无额外 VT 开销 |
| 循环写 IMap 风险 | 其他节点收到 broadcast 后再 storeSession → 又 IMap.put → 又 broadcast | EntryListener 收到事件后调 `storeSessionLocalOnlyAsync`（**不碰 IMap**），零循环 |
| EntryListener 阻塞集群线程 | N/A | EntryListener 只做 `cache.put + queue.offer`（微秒级），Hazelcast 事件线程立即释放 |
| H2 写放大（同步单条 upsert） | 同 IMap 问题 | 异步批量 flush：2000 条 H2 写 → 20 次 batch upsert（100条/批），SQL 量降 100× |
| 队列满降级 | N/A | `offer()` 失败降级为同步 `storeSessionLocalOnly`，数据零丢失 |
| flush 线程崩溃 | N/A | `flushLoop` catch-all 后自动 `startFlushThread()` 自愈 |
| 代码侵入 | Mqtt_3_4_connect、DisconnectCtrl、TimerUtil 三处都要加 broadcast | 仅 JmqttCluster 内注册 EntryListener，业务代码零感知 |

#### 8.5.2 storeSession 分层写入

```
storeSession(SessionState)   — broker-A 本地 CONNECT/DISCONNECT 场景（同步，必须立即落盘）:
  [1] storeSessionLocalOnly(SessionState)
      ├── sessionCache.put(clientId, state)     // 本地内存 cache
      └── LocalSessionMapper.insertOrUpdate()   // 本地 H2 落盘 ✅ Web 管理端可查
  [2] JmqttCluster.sessionMap.put(clientId, state)  // Hazelcast IMap（真相源）
      └── Hazelcast 自动跨节点分发 EntryEvent

storeSessionLocalOnlyAsync(SessionState)   — broker-B/C EntryListener 场景（异步，批量 flush）:
  [1] sessionCache.put(clientId, state)         // 立即返回（微秒级）
  [2] h2FlushQueue.offer(state)                 // 有界队列 (容量 8192)
      └── offer 失败 → 降级 storeSessionLocalOnly() 同步写
      └── flushThread (单线程守护) 消费:
          两阶段批量: take() → drainTo(100) → poll(10ms) 等待窗口内更多消息
          → DB.batchOperate(BATCH Executor + 单次 commit) { mapper.insertOrUpdate × N }
          flush 超 100ms 打 warn 日志，失败降级单条重试
```

**flushLoop 三阶段批量消费模式**（与 ClusterMessageDispatcher 同构）：

```java
// Phase 1: 无限阻塞等第一条，零 CPU 空转
SessionState first = h2FlushQueue.take();
List<SessionState> batch = new ArrayList<>(H2_FLUSH_BATCH_SIZE);
batch.add(first);
// Phase 1 drain: 捞 take 到达前已积压的
h2FlushQueue.drainTo(batch, H2_FLUSH_BATCH_SIZE - 1);

// Phase 2: 短窗口等新消息积压（攒批关键）
SessionState next = h2FlushQueue.poll(H2_BATCH_WINDOW_MS, MILLISECONDS);
if (next != null) {
    batch.add(next);
    h2FlushQueue.drainTo(batch, H2_FLUSH_BATCH_SIZE - batch.size());
}
// Phase 3: 真正批量提交（BATCH Executor + 单次 commit）
DB.batchOperate(sqlSession -> {
    SessionMapper mapper = sqlSession.getMapper(SessionMapper.class);
    for (SessionState state : batch) mapper.insertOrUpdate(buildPO(state));
    return null;
});
```

#### 8.5.3 SessionEntryListener 事件处理

```java
static class SessionEntryListener extends EntryAdapter<String, SessionState> {

    // IMap.put (首次) 或 IMap.replace (状态更新) 触发
    @Override
    public void entryAdded(EntryEvent<String, SessionState> event) {
        handleRemoteSession(event);
    }

    @Override
    public void entryUpdated(EntryEvent<String, SessionState> event) {
        handleRemoteSession(event);
    }

    // IMap.remove 触发 (cleanStart=true 或 TTL 过期)
    @Override
    public void entryRemoved(EntryEvent<String, SessionState> event) {
        handleRemoteSessionRemoved(event);
    }

    private void handleRemoteSession(EntryEvent<String, SessionState> event) {
        String clientId = event.getKey();
        SessionState state = event.getValue();
        // ⚠️ 过滤：本节点自己写的 IMap 事件跳过，避免自触发循环
        if (JmqttContext.currentNodeName().equals(state.getBrokerId())) return;
        // 非本节点：写本地 cache + 入 H2 flush 队列（不碰 IMap，不阻塞 Hazelcast 事件线程）
        JmqttContext.getSessionStore().storeSessionLocalOnlyAsync(state);
        // ONLINE 状态：踢掉本地同 clientId 的旧连接（Hazelcast 客户端重连场景）
        if (state.getState() == SessionState.StateEnum.ONLINE) {
            ClientManager.closeClientOnThisNode(clientId);
        }
    }

    private void handleRemoteSessionRemoved(EntryEvent<String, SessionState> event) {
        String clientId = event.getKey();
        // 远端 clearSession 后，本地 ClientManager 也清掉
        ClientManager.removeClientOnThisNode(clientId);
    }
}
```

#### 8.5.4 IMap 配置

| 配置项 | 值 | 说明 |
|--------|-----|------|
| name | `jmqtt:session` | session IMap 名称 |
| TTL | 86400s (24h) | 防止异常断开后 session 永久残留 |
| MaxIdle | 未设置 | 由应用层 store/remove 精确控制，不依赖 Hazelcast idle 清理 |
| 序列化 | Kryo (KryoSerializer) | SessionState 需实现 Kryo 序列化 |
| 成员离开清理 | `Predicates.equal("brokerId", brokerId).removeAll()` | 分片并行过滤，O(匹配数) 删除，无需全量遍历 |

#### 8.5.5 集群 Session 生命周期完整流程

```
Client 连接 broker-A (CONNECT cleanStart=false):
  ① broker-A storeSessionLocalOnly → cache A + H2 A (同步，立即落盘)
  ② broker-A sessionMap.put(clientId, ONLINE) → Hazelcast 分发

Broker-B EntryListener.entryAdded:
  ③ broker-B handleRemoteSession: brokerId != localNode → storeSessionLocalOnlyAsync
  ④ → cache B 立即写入 + h2FlushQueue.offer(state) 入队
  ⑤ flushThread 批量消费 → H2 B batch upsert（IMap 不写，无循环）
  ⑥ 若 sessionCache B 中已有同 clientId 的旧连接 → closeClientOnThisNode

Client 断开 broker-A (DISCONNECT):
  ⑦ broker-A storeSessionLocalOnly → cache A + H2 A (OFFLINE)
  ⑧ broker-A sessionMap.put(clientId, OFFLINE) → Hazelcast 分发

Broker-B EntryListener.entryUpdated:
  ⑨ broker-B handleRemoteSession → storeSessionLocalOnlyAsync → cache B + 入队
  ⑩ flushThread 批量消费 → H2 B (OFFLINE)

Client 在 broker-A 上 Session Expire (cleanStart=true):
  ⑪ broker-A clearSession(clientId, true)
  ⑫ → sessionCache.remove(clientId) + H2 delete
  ⑬ → sessionMap.remove(clientId) → Hazelcast 分发 EntryRemoved

Broker-B EntryListener.entryRemoved:
  ⑭ broker-B handleRemoteSessionRemoved → ClientManager.removeClientOnThisNode
  ⑮ → 本地清理完毕
```

### 8.6 Subscription EntryListener 跨节点同步

#### 8.6.1 设计动机

与 Session 同步改造**完全一致**的架构思路，解决订阅场景下的两个核心问题：

| 问题 | 旧方案（手动 broadcast） | 新方案（IMap EntryListener） |
|------|------------------------|------------------------------|
| 3 节点 2000 client × 5 topic 重连 | 10000 Topic 消息 × 2 节点 × VT = 20000 VT 风暴 | Hazelcast 自动分发 EntryEvent，无额外 VT |
| 循环写 IMap 风险 | 其他节点收到 broadcast 后再 storeSubscription → 又 broadcast | EntryListener 调 `storeSubscriptionLocalOnlyAsync`（不碰 IMap） |
| EntryListener 阻塞集群线程 | N/A | EntryListener 只做 matcher.subscribe + queue.offer（微秒级） |
| H2 写放大 | 每条订阅同步单条 upsert → 10000 次 SQL | 异步批量 flush：10000 条 → ~50 次 batch upsert（200条/批），SQL 降 200× |
| brokerId 归属校验 | SubscriptionDO 存 brokerId，远端节点无法自动判断归属 | subscriptionMap 的 entryRemoved 事件里 brokerId == event.getOldValue().getBrokerId() 直接比对 |

#### 8.6.2 写入分层（与 Session 同步风格一致）

```
客户端 SUBSCRIBE / UNSUBSCRIBE
    │
    ▼
本节点 SubscribeCtrl / UnSubscribeCtrl
    ├─① subscriptionMatcher.subscribe/unSubscribe（本节点内存）
    ├─② sessionStore.storeSubscriptionLocalOnlyAsync  ← 异步队列 offer
    │      └─ 队列满 → 降级同步写（零数据丢失）
    └─③ JmqttCluster.putSubscription / removeSubscription   ← 仅本节点触发 EntryEvent
           │
           ▼
    Hazelcast subscriptionMap (key="clientId:topic", value=Subscription)
           │
    ┌──────┴──────────────────────────────────────────────────┐
    ▼                                                          ▼
本地 EntryListener 收到事件                 远端节点 EntryListener 收到事件
    │                                                          │
    ├─ filter: thisBrokerId == event.brokerId?            ├─ filter: thisBrokerId == event.brokerId?
    │   YES → return（自触发，远端才是我）                  │   NO  → 远端才是我 → 继续
    │                                                          │
    ├─ UPSERT → matcher.subscribe + queue.offer           ├─ UPSERT → matcher.subscribe + queue.offer
    └─ REMOVE → matcher.unSubscribe + queue.offer         └─ REMOVE → matcher.unSubscribe + queue.offer
```

#### 8.6.3 Subscription EntryListener 源码片段

```java
// JmqttCluster.java:SubscriptionEntryListener
@Override public void entryAdded(EntryEvent<String, Subscription> event) {
    handleRemoteSubscriptionAddOrUpdate(event);
}
@Override public void entryUpdated(EntryEvent<String, Subscription> event) {
    handleRemoteSubscriptionAddOrUpdate(event);
}
@Override public void entryRemoved(EntryEvent<String, Subscription> event) {
    if (thisBrokerId.equals(event.getOldValue().getBrokerId())) {
        return;
    }
    // 远端节点：从 matcher 里移除 + 入 H2 flush 队列
    // 注意：这里不能调 delSubscription()（它会同步删 H2 + 再 remove IMap，产生循环）
    subscriptionMatcher.unSubscribe(event.getOldValue().getTopic(), event.getOldValue().getClientId());
    sessionStore.delSubscriptionLocalOnlyAsync(event.getOldValue().getClientId(), event.getOldValue().getTopic());
}
```

#### 8.6.4 三张 IMap 配置（主 Map + 2 张索引 Map）

| Map | Key | Value | 作用 | 清理方式 |
|-----|-----|-------|------|----------|
| `jmqtt-subscription` | `"clientId:topic"` | `Subscription` | **主 Map**，EntryListener 跨节点同步 + 精确增删 | 逐条 remove / batch clean |
| `jmqtt-subscription-index` | `clientId` | `Set<topic>` | **正向索引**，O(1) 按 clientId 查全部订阅 | `remove(clientId)` 一把清 |
| `jmqtt-subscription-broker-index` | `brokerId` | `Set<clientId>` | **反向索引**，O(1) 按 brokerId 清理（成员离开） | `remove(brokerId)` 一把清 |

**所有索引 Map 配置**：backup-count=1，无 TTL。主节点主动双写，Hazelcast 自动跨节点同步，EntryListener 回调**不碰索引 Map**（避免循环）。

**查询优先级**：先查索引 Map（O(1)），未命中或索引未初始化时降级主 Map Predicate/遍历。

**双写链路**（以 `putSubscription(brokerId, clientId, topic)` 为例）：
```
① subscriptionMap.put("c1:t1", sub)                 ← 主 Map，触发跨节点 EntryEvent
② subscriptionIndexMap.compute("c1", set.add("t1"))  ← 正向索引
③ subscriptionBrokerIndexMap.compute("brokerA", set.add("c1"))  ← 反向索引
```

#### 8.6.5 成员离开清理（broker 反向索引）

节点 crash 时 Hazelcast `memberRemoved` 回调 → `cleanupSubscriptionsOfNode(brokerId)`：
```java
// O(1) 拿所有属于该 broker 的 clientId 集合
Set<String> clientIds = subscriptionBrokerIndexMap.remove(brokerId);
for (String clientId : clientIds) {
    Set<String> topics = subscriptionIndexMap.remove(clientId);  // O(1)
    for (String topic : topics) {
        subscriptionMap.remove("clientId:topic");                // O(1)
    }
}
// 三张表同步清理，无需全量遍历
```

Session 因为只有一张 Map，用 Predicate removeAll 更简洁：
```java
sessionMap.removeAll(Predicates.equal("brokerId", brokerId));  // 分片并行过滤
```

#### 8.6.6 H2 异步批量 flush（独立队列 + 线程自愈）

三个独立的 flush 队列和守护 VirtualThread，互不影响：

| 参数 | Session (`h2FlushQueue`) | Subscription (`subFlushQueue`) | Retain (`retainFlushQueue`) |
|------|--------------------------|--------------------------------|-----------------------------|
| 队列容量 | 8192 | 65536 | 4096 |
| 单批最大条数 | `H2_FLUSH_BATCH_SIZE=100` | `SUB_FLUSH_BATCH_SIZE=200` | `RETAIN_FLUSH_BATCH_SIZE=50` |
| BATCH_WINDOW_MS | `H2_BATCH_WINDOW_MS=10ms` | `SUB_BATCH_WINDOW_MS=10ms` | `RETAIN_BATCH_WINDOW_MS=50ms` |
| 消费模式 | take + 两阶段批量 | take + 两阶段批量 | take + 两阶段批量 |
| DB 写入 | `DB.batchOperate`（BATCH Executor + 单次 commit） | 同左 | 同左 |
| 慢批次告警 | elapsed > 100ms 打 warn | 同左 | 同左 |
| 批量失败降级 | 逐单同步重试 `storeSessionLocalOnly()` | 逐单同步重试 `storeSubscription()` / `delSubscription()` | 逐单同步重试 `storeRetainMessage()` / `clearRetainMessage()` |
| 线程自愈 | catch-all + `startFlushThread()` 重启 | catch-all + `startSubFlushThread()` 重启 | catch-all + `startRetainFlushThread()` 重启 |

**三阶段批量消费**（以 Subscription flush 为例）：
```java
// Phase 1: take() 无限阻塞，零 CPU 空转
SubFlushTask first = subFlushQueue.take();
List<SubFlushTask> batch = new ArrayList<>(SUB_FLUSH_BATCH_SIZE);
batch.add(first);
// Phase 1 drain: 捞 take 前已积压的
subFlushQueue.drainTo(batch, SUB_FLUSH_BATCH_SIZE - 1);

// Phase 2: poll(10ms) 短窗口攒批
SubFlushTask next = subFlushQueue.poll(SUB_BATCH_WINDOW_MS, MILLISECONDS);
if (next != null) {
    batch.add(next);
    subFlushQueue.drainTo(batch, SUB_FLUSH_BATCH_SIZE - batch.size());
}
// Phase 3: 真正批量提交
DB.batchOperate(sqlSession -> {
    SubscriptionMapper mapper = sqlSession.getMapper(SubscriptionMapper.class);
    for (SubFlushTask task : batch) {
        if (task.type() == SubFlushTaskType.UPSERT) mapper.upsert(...);
        else mapper.delete(...);
    }
    return null;
});
```

**优雅关闭**：`drainAndFlushAll()` 同时 drain Session + Subscription + Retain 三个队列，最后一次批量刷 H2。

#### 8.6.7 完整生命周期

**订阅**：
```
① 客户端 SUBSCRIBE → SubscribeCtrl
② matcher.subscribe (本节点内存)
③ sessionStore.storeSubscriptionLocalOnlyAsync → subFlushQueue （异步批量 upsert H2）
④ JmqttCluster.putSubscription → subscriptionMap.put(key, subscription)
⑤ Hazelcast 分发 EntryEvent 到所有节点（含本节点）
⑥ 本节点 SubscriptionEntryListener: brokerId 匹配 → 跳过（自己已经做了）
⑦ 远端节点 SubscriptionEntryListener: brokerId 不匹配 → matcher.subscribe + queue.offer
⑧ 远端 subFlushThread 批量 upsert 到 H2
⑨ 保留消息查询：RetainDispatcher.acceptRetainQuery() → queryQueue （异步查 H2 + 下发）
   └── offer 失败 → 降级同步 getRetainMsg() + messageDispatcher.send()
```

**取消订阅**：
```
① 客户端 UNSUBSCRIBE → UnSubscribeCtrl
② matcher.unSubscribe (本节点内存)
③ sessionStore.delSubscription (同步删 H2)
④ JmqttCluster.removeSubscription → subscriptionMap.remove(key)
⑤ Hazelcast 分发 entryRemoved 到所有节点
⑥ 远端节点 SubscriptionEntryListener: brokerId 不匹配 → matcher.unSubscribe + queue.offer
⑦ 远端 subFlushThread 批量 delete 到 H2
```

**cleanStart / 节点 crash 清理**：
```
① cleanStart=true: clearSubscriptionAndSubTree → 删 matcher + clearSubscription(H2) + clearSubscriptionsOfClient(删除 subscriptionIndexMap 一把清 + 主 Map 逐个 remove)
② 节点 crash: Hazelcast memberRemoved → cleanupSubscriptionsOfNode:
   - Session: sessionMap.removeAll(Predicates.equal("brokerId", brokerId))  // 分片并行过滤
   - Subscription: subscriptionBrokerIndexMap.remove(brokerId) → O(1) 拿 clientIds → 逐个删 index + 主 Map（三张表联动）
③ subscriptionMap.entryRemoved → 远端节点自动 unSubscribe + 清 matcher + H2 flush
```

#### 8.6.8 已修复 Bug 清单

| Bug | 位置 | 修复 |
|-----|------|------|
| **UnSubscribe 反向写入**：原取消订阅链路错误调用 `storeSubscription`（upsert）而非 `delSubscription`，导致 UNSUBSCRIBE 反而把订阅关系写回 H2 | `UnSubscribeCtrl` | 改为 matcher.unSubscribe + `delSubscriptionLocalOnlyAsync`（异步批量删 H2）+ `JmqttCluster.removeSubscription`（双删 IMap 三张表） |
| **SessionStore 接口缺失**：JmqttCluster 改造后需要调用 `storeSubscriptionLocalOnlyAsync` / `delSubscriptionLocalOnlyAsync`，但 SessionStore 接口无此方法 | `SessionStore.java` | 新增 4 个 default 方法：`storeSessionLocalOnlyAsync`、`storeSubscriptionLocalOnlyAsync`、`delSubscriptionLocalOnlyAsync`、`clearSubscriptionsOfClient`，默认回退到同步实现 |
| **flushBatch 伪批量**：原 flushBatch 内用 `DB.operate`（`openSession(autoCommit=true)`），for 循环内每条 SQL 立即提交——虽包在 lambda 里，本质还是逐条刷 H2 | `LocalSessionStore.flushBatch` / `LocalSessionStore.subFlushBatch` / `LocalMessageStore.retainFlushBatch` | 新增 `DB.batchOperate`：`openSession(BATCH, false)` + 手动 commit，三个 flushBatch 统一替换 |
| **cleanup 全量遍历**：原 `cleanupSessionsOfNode` 和 `cleanupSubscriptionsOfNode` 均需 O(N) 全量 scan sessionMap / subscriptionMap | `JmqttCluster.java` | Session：`sessionMap.removeAll(Predicates.equal("brokerId", brokerId))` 分片并行过滤；Subscription：新增反向索引 `subscriptionBrokerIndexMap`，O(1) 拿 clientIds |
| **flush 线程 CPU 空转**：原 flush 线程用 `poll(timeout)` 等待，队列空时定期唤醒检查（即使无消息） | 三个 flushLoop | 改为 `take()` 无限阻塞（零 CPU 唤醒）+ `drainTo` + `poll(短窗口)` 两阶段批量，与 ClusterMessageDispatcher 同构 |
| **Retain 消息线程爆炸 + 广播风暴**：原 `MessageStore.retainHandle()` 每条 retain 都 `Thread.startVirtualThread()` + 逐条 `JmqttCluster.broadcast()`，高并发下线程数 N + 广播 N 次 ITopic.publish | `MessageStore.retainHandle()` / `MessageDispatcher` 过期 retain 清理 | 新建 `RetainDispatcher`：store 队列攒批 64 条/批 + `RETAIN_BATCH` 事件一次广播整个 List；远端 `RetainBatchMessageHandler` 批量处理 |
| **订阅 Retain 查询阻塞 Netty**：原 `Mqtt_3_4_subscription.subscribe()` 在 Netty 线程里同步 `messageStore.getRetainMsg(subTopic)` 查 H2，N 个订阅 = N 次 H2 查询，Netty 线程被卡死 | `Mqtt_3_4_subscription.java:79` | RetainDispatcher 新增独立 query 队列（4096）+ query 线程（128 条/批，20ms 窗口），订阅时仅 `offer()` 零阻塞，H2 查询 + messageDispatcher.send() 在独立线程中完成 |

---

### 8.7 RetainDispatcher — 保留消息异步处理

#### 8.7.1 设计动机

保留消息有两条天然需要异步化的链路：

| 链路 | 原问题 |
|------|--------|
| **写入/广播** | 每条 retain 消息 `Thread.startVirtualThread()` + 逐条 `JmqttCluster.broadcast()`（= N 次 ITopic.publish），高并发下线程爆炸 + 集群广播风暴 |
| **订阅查询** | `subscribe()` 在 Netty 事件线程内同步 `getRetainMsg()` 查 H2，N 个订阅 = N 次 H2 查询，Netty 阻塞雪崩 |

RetainDispatcher 将两条链路拆成**独立的两个队列 + 两个独立消费线程**，互不干扰。

#### 8.7.2 整体架构

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                             RetainDispatcher                                  │
│                                                                              │
│  acceptStoreRetain()  ──┐                                                   │
│  acceptClearRetain()   ──┤                                                   │
│                          ▼                                                   │
│              ┌───────────────────────┐                                       │
│              │  retainQueue (8192)    │                                       │
│              │  Store / Clear 任务    │                                       │
│              └───────────┬───────────┘                                       │
│                          │ take() + drainTo() + poll(50ms)                    │
│                          ▼                                                   │
│              ┌───────────────────────┐     Retain store Thread (Virtual)      │
│              │  processStoreBatch()  │                                       │
│              │    每条 → LocalOnlyAsync  │  ← LocalMessageStore.retainFlushQueue │
│              │    批量 → RETAIN_BATCH  │  ← 1 次 ITopic.publish()             │
│              └───────────────────────┘                                       │
│                                                                              │
│  acceptRetainQuery() ──┐                                                     │
│  (订阅时触发)           ▼                                                     │
│              ┌───────────────────────┐                                       │
│              │  queryQueue (4096)     │                                       │
│              │  RetainQueryTask       │  (subscription + subTopic)            │
│              └───────────┬───────────┘                                       │
│                          │ take() + drainTo() + poll(20ms)                    │
│                          ▼                                                   │
│              ┌───────────────────────┐     Retain query Thread (Virtual)      │
│              │  processQueryBatch()   │                                       │
│              │    getRetainMsg(topic) │  ← 异步查 H2（不阻塞 Netty）            │
│              │    messageDispatcher.send()  ← 复用已有发送链路                 │
│              └───────────────────────┘                                       │
│                                                                              │
│  降级保障：offer 失败 → 同步 fallback（不丢消息）                                │
│  自愈：两个线程各自 catch-all + 重启                                            │
│  优雅关闭：stop() → drain 两个队列 → 最后一次批量处理                           │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### 8.7.3 双队列参数对比

| 参数 | Store 队列（retainQueue） | Query 队列（queryQueue） |
|------|--------------------------|--------------------------|
| 队列容量 | 8192 | 4096 |
| 单批最大条数 | 64 | **128**（查询任务轻量，攒更多） |
| BATCH_WINDOW_MS | 50ms | **20ms**（订阅后希望尽快收到 retain，延迟敏感） |
| 慢批次告警 | > 100ms | > 200ms |
| 下游消费 | LocalMessageStore.retainFlushQueue（异步批量 H2）+ JmqttCluster.broadcast（RETAIN_BATCH） | messageStore.getRetainMsg（查 H2）+ messageDispatcher.send（下发） |

#### 8.7.4 为什么 Store 和 Query 用两条独立线程？

| 对比 | 合并一条线程 | 两条独立线程 ✓ |
|------|-------------|---------------|
| 相互影响 | Store 批量 H2 写入慢时，Query 被卡住，订阅者收不到 retain | 互不干扰，Store 不影响 Query 响应延迟 |
| 攒批效率 | 两类任务混在一起，batch 大小不稳定 | 各自独立攒批，Store 攒 64 条 / Query 攒 128 条 |
| 故障隔离 | Query 线程挂了会连带 Store 也停 | 各自 catch-all 自愈，互不影响 |

#### 8.7.5 接入点清单

| 入口 | 改造前 | 改造后 |
|------|--------|--------|
| `MessageStore.retainHandle()` | `Thread.startVirtualThread()` + 同步 LocalOnlyAsync + 单条 broadcast | `RetainDispatcher.acceptStoreRetain/acceptClearRetain()` 入队 |
| `MessageDispatcher` 过期 retain 清理 L166-170 | 同步 `clearRetainMessage()` + 单条 broadcast | `RetainDispatcher.acceptClearRetain()` 入队 |
| `Mqtt_3_4_subscription.subscribe()` L79 | Netty 线程同步 `getRetainMsg()` 查 H2 + send | `RetainDispatcher.acceptRetainQuery()` 入队 |
| `JmqttBroker` 启动 | — | `RetainDispatcher.init(messageStore, messageDispatcher)` → `start()` |
| `JmqttBroker` 关闭 | — | `RetainDispatcher.getInstance().stop()` → drain 两个队列 |

#### 8.7.6 集群 RETAIN_BATCH 广播链路

```
RetainDispatcher.processStoreBatch(batch)
  │
  ├── for each task:
  │     messageStore.storeRetainMessageLocalOnlyAsync()
  │       → LocalMessageStore.retainFlushQueue  (H2 异步批量 flush)
  │
  ├── records = batch.map(task → RetainMessageRecord)
  │
  ├── JmqttCluster.broadcast(RETAIN_BATCH, List<Record>)  ← 1 次 ITopic.publish
  │     │
  │     ▼
  │   远端节点 RetainBatchMessageHandler.handle():
  │     for each record in records:
  │       if message != null: storeRetainMessageLocalOnlyAsync()  → retainFlushQueue
  │       else:              clearRetainMessageLocalOnlyAsync()   → retainFlushQueue
  │
  └── 降级：broadcast 失败 → 逐条 RETAIN 单播（不丢消息）
```

#### 8.7.7 订阅 Retain 查询链路

```
Client SUBSCRIBE → SubscribeCtrl → subscribe()
  │
  ├── matcher.subscribe()           // 同步
  ├── storeSubscriptionLocalOnlyAsync()  // 入 subFlushQueue
  ├── JmqttCluster.putSubscription()     // 入 subscriptionMap
  │
  └── RetainDispatcher.acceptRetainQuery(subscription, subTopic)
        │ offer() → 立即返回（零阻塞）
        ▼
      queryQueue (4096)
        │ take() + drainTo() + poll(20ms)
        ▼
      Retain query Thread
        │
        └── processQueryBatch(batch):
              for each RetainQueryTask:
                List<Message> retainList = messageStore.getRetainMsg(subTopic)  ← H2 查询（异步）
                for each msg:
                  messageDispatcher.send(subscription, msg)  ← 走已有发送链路
```

---

## 9. 存储架构

### 9.1 存储分层

```
请求路径: Client → Netty → Ctrl → Store
                                    │
                         ┌──────────┴──────────┐
                         ▼                      ▼
                  LocalSessionStore       LocalMessageStore
                         │                      ▲
                   ┌─────┴───────┐         ┌────┴─────┐
                   ▼             ▼         ▼          ▼
              ConcurrentHashMap  H2      RetainDispatcher  H2
              (QoS 过程消息)    (会话)   (双队列:Store+Query) (遗嘱/保留)
                       │             │
                       │   storeSession() 分层写入
                       │             │
                       ▼             ▼
           ┌────────────────────────────────────────┐
           │        Hazelcast IMap (4 张表)           │
           │                                          │
           │  sessionMap           key=clientId       │
           │  subscriptionMap      key=clientId:topic │
           │  subscriptionIndexMap key=clientId       │
           │  subscriptionBrokerIndexMap key=brokerId │
           └────────────────────────────────────────┘
                       │ EntryListener 自动跨节点同步
                       │ 不碰索引 Map（避免循环）
                       ▼
           ┌────────────────────────────────────────┐
           │  EntryListener 回调 (微秒级返回)          │
           │  ┌────────────┐  ┌────────────┐       │
           │  │ matcher    │  │ queue.offer │       │
           │  │ .subscribe │  │  (有界队列)  │       │
           │  └────────────┘  └──────┬─────┘       │
           └─────────────────────────┼─────────────┘
                                     │
                                     ▼
         ┌───────────────────────────┼───────────────────────────┐
         ▼                           ▼                           ▼
  Session flush               Subscription flush             Retain flush
  (take + 2阶段批量)           (take + 2阶段批量)           (take + 2阶段批量)
  100条/批  10ms窗口           200条/批  10ms窗口            50条/批  50ms窗口
         │                           │                           │
         └───────────────────────────┼───────────────────────────┘
                                     ▼
                          DB.batchOperate
                  (MyBatis BATCH Executor
                   + 单次 commit)
                                     │
                                     ▼
                                   H2

RetainDispatcher 独立链路（不经过 EntryListener）:
  retainQueue(8192) → storeThread(64条/批,50ms窗口) → LocalOnlyAsync → retainFlushQueue → H2
                                                  → JmqttCluster.broadcast(RETAIN_BATCH) → 远端节点
  queryQueue(4096)  → queryThread(128条/批,20ms窗口) → getRetainMsg(异步查H2) → messageDispatcher.send()
```

### 9.2 数据存储策略

| 数据 | 内存缓存 | H2 持久化 | IMap 分布式 | 创建时机 | 清理时机 |
|------|----------|----------|------------|----------|----------|
| 会话状态 | SessionState | Session (PO) | ✅ `sessionMap` TTL=86400s | CONNECT | DISCONNECT / Session Expiry / IMap TTL |
| 订阅关系 | SubscriptionMatcher 树 | SubscriptionDO | ✅ `subscriptionMap` 无 TTL | SUBSCRIBE | UNSUBSCRIBE / cleanStart / 节点 crash 清理 |
| 订阅正向索引 | ❌ | ❌ | ✅ `subscriptionIndexMap` key=clientId | putSubscription 双写 | removeSubscription / clearSubscriptionsOfClient |
| 订阅反向索引 | ❌ | ❌ | ✅ `subscriptionBrokerIndexMap` key=brokerId | putSubscription 双写 | 节点 crash 清理 / removeSubscription |
| QoS 1/2 Inflow | recCache | ❌ | ❌ | PUBREC 后 | PUBREL 后 |
| QoS 1 Outflow | sendCache | ❌ | ❌ | PUBLISH 发出 | PUBACK 后 |
| QoS 2 Outflow | sendCache + secTwoCache | ❌ | ❌ | PUBLISH 发出 / PUBREL 发出 | PUBREC 后 / PUBCOMP 后 |
| 离线消息 | ❌ | OfflineMessage | ❌ | PUBLISH 时客户端离线 | 客户端重连上线 |
| 遗嘱消息 | ❌ | WillMessage | ❌ | CONNECT 时 | DISCONNECT / 遗嘱触发 |
| 保留消息 | ❌（无内存缓存，RetainDispatcher 双队列异步处理） | RetainMessage | ❌ | PUBLISH retain=1 | 同 topic 覆盖 / 遗嘱触发 / RetainDispatcher.clearRetain |
| 定时任务 | ❌（时间轮内存） | ScheduleTask | ❌ | TimerUtil.add | cancel / 执行完成 |

### 9.3 DB.batchOperate — 真正批量

原来的 `DB.operate` 内部是 `openSession(autoCommit=true)`，for 循环内每条 mapper 调用**立即自动提交**——虽包在一个 lambda 里，但本质还是逐条刷 H2。

新增 `DB.batchOperate`：
```java
public <R> R batchOperate(DBCallback<R> dbCallback) {
    try (SqlSession sqlSession = sqlSessionFactory.openSession(
            ExecutorType.BATCH, false)) {       // BATCH + 非 auto-commit
        R result = dbCallback.operate(sqlSession);
        sqlSession.commit();                    // 一次提交所有攒的 SQL
        sqlSession.clearCache();
        return result;
    }
}
```

| 对比 | `DB.operate` | `DB.batchOperate` |
|------|-------------|-------------------|
| ExecutorType | SIMPLE | BATCH |
| auto-commit | ✅ true | ❌ false |
| commit 次数 | 每条 SQL 1 次 | **整个批次 1 次** |
| H2 WAL 刷盘 | N 次独立事务 | 1 次批量事务 |
| 使用场景 | 单条查询/写入 | flushBatch 批量刷盘 |

**MyBatis BATCH 底层做了什么**：复用同一个 PreparedStatement，把参数 `addBatch()` 入队，`executeBatch()` 一次性提交。H2 的驱动会把它转成高效的内部批量协议；MySQL/PG 如果开了 `rewriteBatchedStatements=true`，会自动拼成 `INSERT INTO t VALUES (),( ),( )` 单条大 SQL。

### 9.4 H2 连接

```
jdbc:h2:file:/opt/jmqtt/jmqtt;AUTO_SERVER=true;MODE=MYSQL
```

- `AUTO_SERVER=true`：多进程共享文件模式（集群时各节点独立文件，Hazelcast 负责同步）
- `MODE=MYSQL`：兼容 MySQL 语法
- ⚠️ 开发环境需手动创建 `/opt/jmqtt/` 目录，或修改 `LocalDB.java` 中的路径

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
- Hazelcast 分布式对象操作必须 try-catch（集群节点关闭时会抛 HazelcastInstanceNotActiveException）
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

**三态**：

| 值 | 名称 | 行为 |
|----|------|------|
| 0 | SEND_AT_SUBSCRIBE | 订阅时发送所有匹配 retain 消息 → **Mqtt_3_4_subscription.subscribe()** 中 RetainDispatcher 异步查询下发 |
| 1 | SEND_AT_SUBSCRIBE_IF_NOT_YET | 仅当订阅者没有过该 topic 的活跃订阅时发送（`subscribe` 返回 `boolean` 判断是否新订阅） |
| 2 | DONT_SEND | 不发送 retain 消息 → subscribe() 跳过 retain 查询 |

**实现位置**：`Mqtt_3_4_subscription.shouldPushRetain(retainHandling, isNew)` 封装三态判断，subscribe() 中调用：
```java
boolean shouldPush = shouldPushRetain(option.getRetainHandling(), isNewSubscription);
if (shouldPush) {
    RetainDispatcher.acceptRetainQuery(subscription, subTopic);
}
```

**新增接口返回值**：`SubscriptionMatcher.subscribe()` 从 `void` 改为 `boolean subscribe(Subscription subscription)`，返回 `true` 表示新订阅、`false` 表示已存在，供 retainHandling=1 判断使用。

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
| 10 | ~~延迟发布 `$delay`~~ | timer | ✅ 已实现（异步批量 flush + CAS 并发控制 + QoS 回复完成后拦截） |
| 11 | ~~定时任务异步批量 flush~~ | timer | ✅ 已实现（ScheduleTaskScheduler.flushQueue） |
| 12 | ~~离线消息异步批量 flush + maxOfflineMsgNum 自动 trim~~ | store | ✅ 已实现 |
| 13 | ~~共享订阅失效 Bug 修复~~ | subscribe | ✅ 已实现（matchShareGroup 独立方法） |
| 14 | ~~QUIC 传输支持（RFC 9220）~~ | netty | ✅ 已实现（QuicServer + Netty quiche + 零业务改动复用） |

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
| 集群消息转发 | Hazelcast Queue | 完全独立于传输层 ✅ | ❌ |
