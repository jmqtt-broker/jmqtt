# AGENTS.md — JMQTT 协作指南

> 本文档面向 AI Agent（IDE 助手、代码生成器）和人类协作者。定义**禁止行为清单**、**编码红线**和**修改后必须执行的检查项**。
>
> 读完后你应该清楚：**什么绝对不能做**、**改代码时哪些不变量必须保持**、**提交前要对哪些 Checklist 打勾**。

---

## 1. 技术栈（速查）

| 组件 | 版本 | 备注 |
|------|------|------|
| Java | 21 | Virtual Thread 语法、pattern matching 可用 |
| Netty | 4.2.16.Final | MQTT Codec + HashedWheelTimer + QUIC |
| Apache Ignite | 2.18.0 | 集群 + 分布式存储；10 个 IgniteCache（含 ACL 规则、黑名单缓存）+ ContinuousQuery + messaging |
| Hutool | 5.8.46 | 工具库 + YAML 配置加载 |
| SnakeYAML | 2.7 | 配置解析 |
| SLF4J / Logback | 2.0.18 / 1.5.34 | 日志 |
| Lombok | 1.18.40 | 简化代码 |
| Spring Boot | 见 starter/server pom | 可选集成层（core 模块零 Spring） |

> ⚠️ 项目已从 Hazelcast 迁移到 Ignite。文档/注释中若残留 Hazelcast、MyBatis-Plus、H2 持久化、Kryo 字样，均为历史遗留，不再反映当前实现。

---

## 2. 绝对禁止行为

### 2.1 框架依赖

| ❌ 禁止 | 原因 |
|---------|------|
| 在 `jmqtt-core` 引入 Spring / Spring Boot 依赖 | core 模块定位是"零 Spring"；Spring 只在 starter / server 集成层使用 |
| 使用 `synchronized` 关键字 | 容易死锁、锁范围难以精确；用 CAS / Concurrent 集合 / ReentrantLock |
| 使用 `ThreadLocal` | Virtual Thread 数量大时易内存泄漏 |
| 在业务代码中 `Thread.sleep()` | 阻塞线程且无超时控制；用 HashedWheelTimer 定时任务 |

### 2.2 日志 & 异常

| ❌ 禁止 | 替换 |
|---------|------|
| `System.out.println` / `System.err.println` | `log.info/warn/error`（Lombok @Slf4j） |
| `printStackTrace()` | 统一 `log.error("msg", e)` |
| 吞异常 | 至少 `log.warn/error`，或向上抛；**禁止**空 `catch (Exception e) {}` |
| 跨层抛 RuntimeException | 业务异常用 `BrokerException.of(Reason.XXX)`；连接异常用 `ConnectException.of(MqttConnectReturnCode.XXX)` |

### 2.3 MQTT 协议语义红线

| ❌ 禁止 | 原因 |
|---------|------|
| cache/release 状态绑死 `future.success` | 网络回执失败时业务状态丢失；**cache 必须先于 write** |
| acquire/release 配额不配对 | QoS 1/2 配额泄漏静默累积，最终 Receive Maximum 耗尽 |
| 两步非原子 acquire | `if (count > 0) count--` 并发时可能变负数；**必须 CAS 自旋** |
| 重发 PUBLISH(QoS 2) 重复 acquire | existInboundMsg 前置拦截，重发只回 PUBREC，不重复配额 |
| QoS 0 消息走配额 acquire | QoS 0 不等待回执，永远不会 release |
| ConcurrentHashMap 外层 entry 不清理 | `Map<clientId, Map<msgId, ...>>` 中 clientId 外层 entry 永久累积 |

### 2.4 Ignite 红线

| ❌ 禁止 | 原因 |
|---------|------|
| 集群 DTO 用 Java `record` | Ignite BinaryMarshaller 反射 set 字段反序列化，final 字段抛 `IllegalAccessException`，跨节点消息静默丢失；用普通 POJO |
| Ignite 缓存读写不 try-catch | 集群关闭 / 节点离开期间抛 `CacheInvalidStateException` 等导致线程崩溃 |
| ContinuousQuery 回调里写 subscriptionCache | 会自触发循环；**回调只更新本地订阅树，不碰缓存** |
| remoteFilter 里调 `CLUSTER.cluster().localNode().id()` | filter 在远端节点执行，拿到的是远端 id；**用序列化的 `selfBrokerId` 快照比对 `Subscription.brokerId`** |
| 订阅缓存放持久化区 | 后启动节点从本地磁盘恢复 stale 分区，扫不到在线订阅；用非持久化区 + `CacheRebalanceMode.SYNC` |
| 注册 ContinuousQuery 后不调 `query(q)` | localListener 永远不触发；必须持有 `QueryCursor` 引用 |

### 2.5 其他

| ❌ 禁止 | 原因 |
|---------|------|
| 在 `ConcurrentHashMap.computeIfAbsent` lambda 中做慢操作 | lambda 执行期间 Map 持锁，阻塞所有其他操作 |
| Ignite 日志不静默 | 保持 `cluster.igniteLogEnabled: false`（NullLogger），避免刷屏 |
| 硬编码网络 IP / 端口 / 路径 | 走 yml 配置；集群端口走 `cluster.port` / `cluster.communicationPort` |

---

## 3. 编码红线（必须遵守）

### 3.1 CAS 原子操作

```java
// ✅ 唯一正确写法
public boolean acquire() {
    while (true) {
        int current = quota.get();
        if (current <= 0) return false;
        if (quota.compareAndSet(current, current - 1)) return true;
    }
}

public void release() {
    while (true) {
        int current = quota.get();
        if (current >= receiveMaximum) return;
        if (quota.compareAndSet(current, current + 1)) break;
    }
}
```

### 3.2 Virtual Thread 启动

```java
// ✅ 每报文一个 VT
Thread.startVirtualThread(() -> ctrlTable.get(type).processCtrl(ctx, msg));

// ✅ 批量分发用 VT Executor
ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
executor.submit(new DispatcherTask(batch));
```

### 3.3 Ignite 分布式操作兜底

```java
// ✅ 缓存读写必须 try-catch，失败就地降级
try {
    return sessionCache.get(clientId);
} catch (Exception e) {
    log.debug("getSession from cluster cache failed, clientId={}", clientId, e);
    return null;
}
```

```java
// ✅ 关闭前先关 ContinuousQuery cursor，再关 Ignite；AtomicBoolean 守卫并发关闭
if (!SHUTTING_DOWN.compareAndSet(false, true)) return;
try { subQueryCursor.close(); } catch (Exception e) { log.warn(...); }
try { CLUSTER.close(); } catch (Exception ignored) {}
```

### 3.4 SessionStore 缓存清理

```java
// ✅ 外层 entry 一并 remove
public Message releaseOutboundMsg(String clientId, Integer msgId) {
    ConcurrentHashMap<Integer, Message> v = outboundCache.get(clientId);
    if (msgId == null) {
        if (v != null) v.clear();
        outboundCache.remove(clientId);   // ← 关键
        return null;
    }
    return v != null ? v.remove(msgId) : null;
}
```

### 3.5 日志级别选择

| 级别 | 场景 |
|------|------|
| `log.error` | 异常捕获、启动/关闭失败、资源泄漏 |
| `log.warn` | 非预期但可恢复（重发、配置降级、配额不足） |
| `log.info` | 关键状态（启动完成、端口监听、集群 join、连接建立/断开） |
| `log.debug` | 高频明细（每报文内容、匹配结果） |

---

## 4. 命名约定

| 类型 | 格式 | 示例 |
|------|------|------|
| 版本差异化 Handler | `Mqtt_{protocol}_{action}` | `Mqtt_3_4_message` / `Mqtt_5_connect` |
| 报文处理器 | `{MqttType}Ctrl` | `ConnectCtrl` / `PubRecCtrl` |
| Handler 接口 | `{Action}Handler` | `MessageHandler` / `SubscriptionHandler` |
| Store 接口 | `{Entity}Store` | `SessionStore` / `MessageStore` |
| Store 单机实现 | `Local{Entity}Store` | `LocalSessionStore` |
| PO（数据库实体） | `{Entity}` | `Session` / `ScheduleTask` |
| Mapper | `{Entity}Mapper` | `SessionMapper` / `ScheduleTaskMapper` |
| DTO / Record | `{Action}Record` | `ClusterMessageRecord` / `ClusterSessionRecord` |
| 工具类 | `{Name}Util` / `{Name}Helper` | `MessageUtil` / `ChannelHelper` |
| 枚举 | `{Name}` | `Reason` / `TimerType` / `SessionState` |

---

## 5. 目录结构速查

```
<!-- 4 个子模块 -->
jmqtt-core/       jmqtt-springboot-starter/   jmqtt-springboot-server/   jmqtt-test/
(Broker 主体)     (自动装配 + Web API)         (Spring Boot 入口)          (测试客户端)

jmqtt-core/src/main/java/com/jmqtt/core/
├── JmqttBroker.java               ⭐ 独立启动入口
├── JmqttContext.java              ⭐ 静态上下文（所有单例从这里拿）
├── cluster/                       Ignite 集群
│   ├── JmqttCluster.java          启停 + 8 缓存 + ContinuousQuery 订阅同步 + baseline
│   ├── ClusterConfig.java         seedNodes / port / communicationPort / nodeName
│   ├── ClusterMessageDispatcher   ignite.message() 广播/单播
│   ├── ClusterUserStore.java      SCRAM 用户缓存（jmqtt-user）
│   ├── Slf4jIgniteLogger.java     Ignite 日志桥接
│   ├── ClusterMessage.java        集群消息封装
│   ├── record/ClusterMessageRecord.java  跨节点消息 DTO（普通 POJO，禁用 record）
│   └── handler/                   集群消息处理器（PublishMessageHandler）
├── config/
│   ├── JmqttConfig.java           顶层配置对象
│   ├── ConfigSync.java            集群统一配置（jmqtt-global-broker-config）
│   └── LocalConfig.java
├── netty/                         网络层（TCP/WS/SSL/QUIC）
│   ├── NettyServer.java
│   ├── QuicServer.java            QUIC 传输（可选）
│   ├── session/ClientSession.java  单连接会话
│   └── event/ChannelEvent.java
└── mqtt/                          ⭐ 协议核心
    ├── auth/                      JmqttAuth + SCRAM (scram/)
    ├── helper/
    │   ├── Reason.java            MQTT v5 原因码
    │   ├── MessageUtil.java       消息构建工具
    │   ├── ReceiveMaximumManager  ⭐ 配额管理（CAS 自旋）
    │   └── TopicAliasManager      TopicAlias 双向映射
    ├── model/
    │   ├── Message.java           统一消息模型
    │   ├── MessageHeader.java     Header Key 常量
    │   └── Subscription.java
    ├── control/
    │   ├── BaseCtrl.java          版本分发基类
    │   ├── PublishCtrl.java       等 11 个 Ctrl（含 AuthCtrl）
    │   ├── handler/               Mqtt_3_4_xxx / Mqtt_5_xxx
    │   └── dispatcher/            MessageDispatcher + ReSendDispatcher
    ├── store/
    │   ├── SessionStore.java      ⭐ 会话存储接口
    │   ├── LocalSessionStore.java   本地 ConcurrentHashMap + IgniteCache
    │   ├── MessageStore.java      ⭐ 遗嘱/保留消息（直接读写 IgniteCache）
    │   └── LocalMessageStore.java
    ├── subscribe/
    │   └── DefaultSubscriptionTreeMatcher.java  ⭐ 主题树
    └── timer/
        ├── TimerUtil.java         ⭐ 业务调用入口
        ├── ScheduleTaskScheduler  HashedWheelTimer 核心
        └── LocalDBScheduleTaskStorage.java
```

---

## 6. 修改后必须打勾的 Checklist

### 6.1 改了 MQTT 报文处理（Ctrl / Handler）

- [ ] 版本分流正确：`Mqtt_3_4_xxx` 和 `Mqtt_5_xxx` 分别处理了吗？
- [ ] BaseCtrl.preCheck() 没漏掉调用？
- [ ] QoS 流程幂等吗？重发消息能正确拦截吗？
- [ ] ReceiveMaximum acquire/release 配对？
- [ ] cache 先于 write 了吗？
- [ ] 没引入 synchronized / Thread.sleep / System.out 吧？

### 6.2 改了 ReceiveMaximumManager / Store 缓存

- [ ] CAS 是原子操作吗？（没有两步非原子）
- [ ] acquire/release 所有退出路径都覆盖了吗？（5 出站 + 2 入站）
- [ ] ConcurrentHashMap 外层 Map entry 有清理吗？
- [ ] QoS 0 不消耗配额吧？

### 6.3 改了 Ignite 集群相关

- [ ] 缓存读写 try-catch Exception 了吗？（关闭/节点离开期间会抛异常）
- [ ] `AtomicBoolean SHUTTING_DOWN` 并发关闭守卫还在吗？
- [ ] 关闭顺序：先关 ContinuousQuery cursor，再 `Ignite.close()`？
- [ ] ContinuousQuery 回调里有没有写 subscriptionCache？（**禁止**，会循环触发）
- [ ] remoteFilter 用的是 `selfBrokerId` 快照而非 `localNode().id()`？
- [ ] 订阅缓存是否非持久化区 + SYNC rebalance？
- [ ] 跨节点 DTO 是普通 POJO 而非 Java record？
- [ ] 新缓存是否配了合适的 region / backups？

### 6.4 改了 MessageDispatcher

- [ ] pollThread 在所有退出路径都重置了 waiting 标志？
- [ ] VT Executor shutdown 了吗？

### 6.5 改了定时调度 TimerUtil

- [ ] Timeout cancel 后 DB 记录也删了？
- [ ] 周期任务 expireAt 更新 + 重 schedule 了吗？
- [ ] 时间轮 dispatch 异常 try-catch 了吗？（不能让时间轮线程崩）

### 6.6 通用

- [ ] 没有引入 Spring 依赖？
- [ ] 没有用 synchronized 关键字？
- [ ] 日志用 logback，不是 System.out？
- [ ] 没有空 catch 吞异常？
- [ ] 新增的依赖在父 pom 的 dependencyManagement 里声明版本了吗？
- [ ] mybatis-plus 没误删 exclusion？
- [ ] 启动 / 关闭时序没被破坏？
- [ ] 改完 `mvn compile` 没报错？

---

## 7. 踩坑速查

| # | 症状 | 根因 | 修复 |
|---|------|------|------|
| 1 | Receive Maximum 逐渐耗尽不再恢复 | acquire 有路径漏掉 release | 核对 5+2 个 release 位置 |
| 2 | 跨节点消息静默丢失，无异常 | 集群消息 DTO 用了 Java `record`，反序列化 set final 字段失败 | 改成普通 POJO + 无参构造器（如 ClusterMessageRecord） |
| 3 | 后启动节点扫不到存量订阅 | 订阅缓存放持久化区，从本地磁盘恢复 stale 分区 | 订阅放非持久化区 + SYNC rebalance + 启动显式 rebalance().get() |
| 4 | ContinuousQuery 回调不触发 | 注册后没调 `subscriptionCache.query(q)`，或没持有 QueryCursor 引用 | 调 query() 并用静态字段持有 cursor，关闭时 close() |
| 5 | 远端订阅同步把自己也同步一遍 | remoteFilter 用了 `localNode().id()`（远端节点上返回远端 id） | 用序列化的 `selfBrokerId` 快照比对 `Subscription.brokerId` |
| 6 | `all partition owners have left the grid` | baseline 残留离线节点 + PARTITIONED 缓存无备份 | 激活后手动 setBaselineTopology(在线节点) + backups=1；旧数据 cleanStorageOnStart |
| 7 | SessionStore 内存持续增长 | 外层 `clientId → Map` entry 没 remove | `release*(clientId, null)` 时 `outerMap.remove(clientId)` |
| 8 | CAS 计数器变负数 | 两步非原子 `if (count>0) count--` | 改成 CAS 自旋 |
| 9 | PUBREL 重发导致异常 PUBCOMP 逻辑 | PubRelCtrl 应该**直接发 PUBCOMP**，不做 release | releaseInboundMsg 返回 null → 跳过 release，直接 PUBCOMP |
| 10 | 节点无法发现彼此 | 端口 / 集群名 / seedNodes 配置不一致 | 核对 port + communicationPort + clusterName + seedNodes（填发现端口）|
| 11 | 订阅缓存在持久化区导致 stale | 见 #3 | 同 #3 |
| 12 | Ignite 启动刷屏 | igniteLogEnabled 未关 | 保持 `cluster.igniteLogEnabled: false`（NullLogger）|

---

## 8. 三个文档的分工

| 文档 | 读者 | 内容 |
|------|------|------|
| **AGENTS.md**（本文档） | AI / 协作者 | 禁止行为、编码红线、修改后 Checklist |
| PROJECT.md | AI / 新成员 | 调用链、热路径、风险点 |
| README.md | 所有人 | 启动命令、配置、常见报错 |

规范详情见 `specs/` 目录：
- `java-code-style.md` — 命名、日志、异常、Lombok 用法
- `mqtt-message-handling.md` — QoS 缓存、配额、幂等三层拦截
- `concurrency.md` — CAS 自旋、VT、ConcurrentHashMap、时间轮、Shutdown 保护
