# JMQTT

[![Java](https://img.shields.io/badge/Java-21%2B-blue)](https://openjdk.org/projects/jdk/21/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![MQTT](https://img.shields.io/badge/MQTT-3.1%20%2F%203.1.1%20%2F%205.0-red)](https://mqtt.org/)

> 去中心化分布式 MQTT Broker，Java 21 + Netty + Apache Ignite。核心模块不依赖 Spring Framework，同时提供 Spring Boot Starter / Server 集成。

---

## 功能特性

- ✅ MQTT 3.1 / 3.1.1 / 5.0 协议完整支持
- ✅ TCP、WebSocket、SSL/TCP、SSL/WebSocket、QUIC 五种传输
- ✅ 基于 Apache Ignite 的分布式集群（种子节点自动发现、Ignite 原生持久化）
- ✅ 分布式缓存存储会话/订阅/消息（无需外部 DB）
- ✅ QoS 0 / 1 / 2 完整消息流程（含幂等处理）
- ✅ MQTT 5 Receive Maximum 双向独立配额管理
- ✅ MQTT 5 Enhanced Authentication — SCRAM-SHA-1 / SCRAM-SHA-256 / SCRAM-SHA-512
- ✅ 遗嘱消息 (Will Message)、保留消息 (Retain Message)、离线消息
- ✅ 基于 Netty HashedWheelTimer 的定时调度模块
- ✅ 全链路 Virtual Thread（Java 21）
- ✅ 主题树订阅匹配（支持 `+`、`#`、`$share/` 共享订阅）

## 环境要求

| 依赖 | 最低版本 |
|------|---------|
| JDK | 21 |
| Maven | 3.8+ |
| 操作系统 | Linux / macOS / Windows |

## 快速开始

### 1. 构建

```bash
# 克隆项目
git clone https://github.com/zt422680855/jmqtt.git
cd jmqtt

# 编译打包（跳过测试）
mvn clean package -DskipTests

# 产物路径
# jmqtt-core/target/jmqtt-core-1.0.0.jar
```

### 2. 启动

**方式 A：使用 classpath + 主类**

```bash
java -cp jmqtt-core/target/jmqtt-core-1.0.0.jar \
     com.jmqtt.core.JmqttBroker
```

**方式 B：指定外部配置文件路径**

```bash
java -cp jmqtt-core/target/jmqtt-core-1.0.0.jar \
     com.jmqtt.core.JmqttBroker \
     --config=/path/to/jmqtt.yml
```

启动成功后会看到类似日志：
```
INFO  c.j.core.JmqttBroker - Jmqtt broker starting...
INFO  c.j.core.netty.NettyServer - Netty server started on port 1883
INFO  c.j.core.JmqttBroker - Jmqtt broker ready.
```

### 3. 验证

**用任何 MQTT 客户端连接测试**（默认账号 `jmqtt / jmqtt`）：

```bash
# 命令行方式（macOS / Linux，需安装 mosquitto 客户端）
mosquitto_sub -h 127.0.0.1 -p 1883 -t "test/topic" -u jmqtt -P jmqtt -v

# 另一个终端发布
mosquitto_pub -h 127.0.0.1 -p 1883 -t "test/topic" -m "hello jmqtt" -u jmqtt -P jmqtt
```

## 配置文件

配置文件位于 `jmqtt-core/src/main/resources/jmqtt.yml`，运行时可通过 `--config=xxx.yml` 指定外部路径。

```yaml
broker:
  anonymous: false          # 是否允许匿名连接
  user: jmqtt               # 用户名
  password: jmqtt           # 密码

netty:
  tcpPort: 1883             # TCP 端口
  websocketPort: 1884       # WebSocket 端口
  sslTcpPort: 8883          # SSL/TCP 端口
  sslWebsocketPort: 8884    # SSL/WebSocket 端口
  enableQuic: false         # QUIC 开关（默认关闭）
  quicPort: 14567           # QUIC 端口（UDP）

cluster:
  clusterName: "JMQTT-CLUSTER"       # 集群名称
  cluster-node-name: "JMQTT-CLUSTER-NODE-LOCAL"  # 当前节点名称，集群内唯一
  port: 5701                          # 发现端口（Discovery，节点加入/故障检测）
  communicationPort: 5702             # 通信端口（缓存同步/跨节点消息），默认 port + 1
  seedNodes: ["127.0.0.1:5701"]       # 种子节点（填发现端口）
  igniteLogEnabled: false             # 是否输出 Ignite 内部日志
  cleanStorageOnStart: false          # 启动时是否清空本地节点存储
```

## 集群部署

多节点集群（同一机器开多个 JVM 做演示）：

```bash
# 节点 A
java -cp jmqtt-core/target/jmqtt-core-1.0.0.jar \
     com.jmqtt.core.JmqttBroker \
     --config=node-a.yml   # node-a.yml: cluster.port=5701, communicationPort=5702

# 节点 B
java -cp jmqtt-core/target/jmqtt-core-1.0.0.jar \
     com.jmqtt.core.JmqttBroker \
     --config=node-b.yml   # node-b.yml: cluster.port=5705, communicationPort=5706,
                           #            seedNodes=["127.0.0.1:5701"]
```

每个节点实际监听两个端口：发现端口（`port`）和通信端口（`communicationPort`，默认 `port + 1`）。种子节点只填发现端口，节点加入后会自动交换通信端口。同机多节点务必给每个节点分配不同的端口对和 `currentNodeName`。

## 数据存储

集群状态统一存放在 Ignite 分布式缓存中（原生持久化，文件落在各节点 `nodeDataPath` 下），无需外部数据库：

| 缓存 | 模式 | 内容 |
|------|------|------|
| `jmqtt-session` | PARTITIONED (backups=1) | 会话状态 |
| `jmqtt-subscription` 及两张索引 | PARTITIONED (backups=1) | 订阅关系 + 正/反向索引 |
| `jmqtt-retain` / `jmqtt-will` / `jmqtt-offline-msg` | PARTITIONED (backups=1) | 保留 / 遗嘱 / 离线消息 |
| `jmqtt-schedule-task` | PARTITIONED (backups=1) | 定时任务 |
| `jmqtt-user` | PARTITIONED (backups=1) | SCRAM 用户凭证（QueryEntity SQL 索引 `JMQTT_USER`，控制台分页查询） |
| `jmqtt-global-broker-config` | REPLICATED | 集群统一配置 |

持久化区（`jmqtt-cold`）与内存区（`jmqtt-hot` / `jmqtt-warm`）在 `BrokerConfig.ignite` 中配置；订阅相关缓存放 `jmqtt-warm` 区，PARTITIONED + backups=1 + SYNC rebalance，本地订阅树通过 `ScanQuery` 全量装载与 CQ 增量同步。`jmqtt-user` 的 SQL 索引依赖 `ignite-indexing` 模块（所有节点类路径均需包含），旧持久化数据未建该索引或仍为 REPLICATED 时需清理后重启。`resources/sql/jmqtt_local.sql` 保留作为历史 DDL，当前运行时不再依赖。

## 常见报错

### `SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder"`

**原因**：classpath 缺少 logback 实现包。
**解决**：`jmqtt-core/pom.xml` 中确保有 `logback-classic` 依赖（父 pom 已声明）。

### Ignite 启动时大量 INFO 日志刷屏

**解决**：保持 `cluster.igniteLogEnabled: false`（默认），此时使用 NullLogger 静默；需要排查时改为 `true` 桥接到 SLF4J。

### `all partition owners have left the grid` — 分区不可用

**原因**：baseline topology 残留已离线节点，且 PARTITIONED 缓存无备份。
**解决**：`JmqttCluster.createIgnite()` 在激活后自动把在线节点写入 baseline；`retain/will/offlineMsg` 缓存已配 `backups=1`。若旧存储中残留离线节点数据，需设置 `cleanStorageOnStart: true` 清理后重启。

### 后启动节点扫不到存量订阅

**原因**：订阅缓存若放在持久化区，后启动节点会优先从本地磁盘恢复旧分区，而非从在线节点 rebalance。
**解决**：订阅缓存使用非持久化区 + `CacheRebalanceMode.SYNC`，启动时显式 `rebalance().get()` 后再全量扫描装载订阅树。

### 节点启动后无法加入集群

**排查顺序**：① 各节点 `clusterName` 是否一致；② `seedNodes` 指向的发现端口是否正确；③ 防火墙是否放行发现端口 + 通信端口及其 range（默认 10 个）；④ 同机多节点是否用了相同的 `currentNodeName`（相同会脑裂）。

## 目录结构

```
jmqtt/
├── pom.xml                          # 父 POM（依赖版本管理，4 个子模块）
├── AGENTS.md                        # AI / 协作者指南
├── PROJECT.md                       # 项目全景文档
├── README.md                        # 本文档
├── jmqtt-core/                      # 核心模块（Broker 主体）
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/jmqtt/core/
│       │   ├── JmqttBroker.java             # 独立启动入口
│       │   ├── JmqttContext.java            # 全局静态上下文
│       │   ├── cluster/                     # Ignite 集群（8 缓存 + ContinuousQuery + messaging）
│       │   │   ├── JmqttCluster.java
│       │   │   ├── ClusterConfig.java
│       │   │   ├── ClusterMessageDispatcher.java
│       │   │   ├── ClusterUserStore.java
│       │   │   └── handler/                 # 集群消息处理器
│       │   ├── common/                      # 工具类
│       │   ├── config/                      # 配置对象 + ConfigSync
│       │   ├── exception/                   # 异常定义
│       │   ├── netty/                       # Netty 网络层（TCP/WS/SSL/QUIC）
│       │   └── mqtt/                       # MQTT 协议核心
│       │       ├── auth/                    # 认证 + SCRAM
│       │       ├── control/                 # 报文处理 Ctrl + handler + dispatcher
│       │       ├── helper/                  # ReceiveMaximumManager, Reason, TopicAliasManager
│       │       ├── model/                   # Message, Subscription
│       │       ├── store/                   # SessionStore / MessageStore（基于 IgniteCache）
│       │       ├── subscribe/               # 主题树匹配
│       │       └── timer/                   # 定时调度模块
│       └── resources/
│           ├── jmqtt.yml
│           ├── logback.xml
│           └── sql/                         # 历史 DDL（运行时不依赖）
├── jmqtt-springboot-starter/        # Spring Boot Starter（自动装配 + Web 管理端 API）
├── jmqtt-springboot-server/         # Spring Boot 启动入口（JmqttApplication）
└── jmqtt-test/                      # 测试客户端（SCRAM / QUIC 演示）
```

## 技术栈

| 组件 | 依赖 | 版本 |
|------|------|------|
| 语言 | OpenJDK | 21 |
| 网络框架 | Netty | 4.2.16.Final |
| QUIC | netty-codec-native-quic | 4.2.16.Final |
| TLS | netty-tcnative-boringssl-static | 2.0.65.Final |
| 集群 / 分布式存储 | Apache Ignite | 2.18.0 |
| 工具库 | Hutool | 5.8.46 |
| 配置解析 | SnakeYAML | 2.7 |
| 日志 | SLF4J + Logback | 2.0.18 / 1.5.34 |
| 简化 | Lombok | 1.18.40 |
| Spring Boot 集成（可选） | Spring Boot Starter / Server | 见各模块 pom |

## License

MIT License — see [LICENSE](LICENSE) for details.
