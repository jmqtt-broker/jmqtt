// 与后端 UserVO 对齐（毫秒时间戳，不含任何密码/hash 字段）
export interface MQTTUser {
  username: string;
  enabled: boolean;
  superuser: boolean;
  builtin: boolean;
  remark?: string;
  createTime: number;
  updateTime: number;
}

// 保留类型定义供 mock 数据兼容，ACL 功能暂不使用
export interface ACLRule {
  id: string;
  userId: string;
  topic: string;
  permission: 'allow' | 'deny';
  action: 'publish' | 'subscribe' | 'pubsub';
  qos: number[];
}

// 与后端 ClientVO 对齐（时间均为毫秒时间戳）
export type ClientStatus = 'ONLINE' | 'OFFLINE' | 'EXPIRED';

export interface ClientSession {
  clientId: string;
  username?: string | null;
  protocolVersion: string;
  version?: number | null;
  status: ClientStatus;
  onlineTime?: number | null;
  offlineTime?: number | null;
  expireTime?: number | null;
  cleanStart?: boolean | null;
  keepalive?: number | null;
  address?: string | null;
  brokerId?: string | null;
}

// 以下与后端 ClientDetailVO 对齐（时间均为毫秒时间戳）
export interface ClientSubscriptionVO {
  topic: string;
  qos: number;
  noLocal?: boolean | null;
  retainAsPublished?: boolean | null;
  retainHandling?: number | null;
  subscriptionIdentifier?: number | null;
}

export interface ClientUserProperty {
  key: string;
  value: string;
}

export interface ClientWillMessage {
  topic?: string | null;
  payload: string;
  qos: number;
  retain: boolean;
  payloadFormatIndicator: boolean;
  willDelayInterval: number;
  messageExpiryInterval: number;
  contentType?: string | null;
  responseTopic?: string | null;
  correlationData?: string | null;
  userProperties?: ClientUserProperty[];
}

export interface ClientConnectionProps {
  sessionExpiryInterval: number;
  receiveMaximum: number;
  maximumPacketSize: number;
  topicAliasMaximum: number;
  requestResponseInfo: boolean;
  requestProblemInfo: boolean;
  retainAvailable: boolean;
  wildcardSubscriptionAvailable: boolean;
  sharedSubscriptionAvailable: boolean;
  subscriptionIdentifierAvailable: boolean;
  userProperties?: ClientUserProperty[];
}

export interface ClientSessionDetail extends ClientSession {
  subscriptions: ClientSubscriptionVO[];
  willMessage?: ClientWillMessage | null;
  connectionProps?: ClientConnectionProps | null;
}

export interface MQTTClient {
  id: string;
  clientId: string;
  username?: string;
  peername: string;
  connectedAt: string;
  keepalive: number;
  protocolVersion: string;
  cleanSession: boolean;
  isBridge: boolean;
  subscriptions: Subscription[];
  messagesReceived: number;
  messagesSent: number;
  bytesReceived: number;
  bytesSent: number;
}

export interface Subscription {
  id: string;
  topic: string;
  qos: number;
  clientId: string;
}

/** 与后端 TopicTreeNodeVO 对齐（按层懒加载，暂不提供 messageCount） */
export interface TopicNode {
  name: string;
  path: string;
  /** 直接挂在该节点上的订阅数 */
  directCount: number;
  /** 该节点及其所有后代节点的订阅数之和 */
  subscriberCount: number;
  hasChildren: boolean;
  /** 是否为 MQTT 通配符或共享订阅节点 */
  wildcard?: boolean;
  /** 直接挂在该节点上的订阅列表 */
  subscriptions?: SubscriptionVO[];
  /** 懒加载后本地缓存的子节点 */
  children?: TopicNode[];
}

export interface RetainedMessage {
  /** topic 即保留消息的唯一键 */
  topic: string;
  /** 消息载荷，后端统一以 Base64 传输 */
  payload: string;
  qos: number;
  /** 存储时间，毫秒时间戳 */
  timestamp: number;
  encoding: 'plain' | 'base64' | 'hex';
  retain: boolean;
  clientId?: string;
  payloadFormatIndicator?: boolean;
  messageExpiryInterval?: number;
  contentType?: string;
  responseTopic?: string;
  correlationData?: string;
  userProperties?: { key: string; value: string }[];
}

export interface OfflineMessage {
  /** 归属客户端（订阅者）clientId */
  clientId: string;
  /** 发布者 clientId */
  publisherClientId?: string;
  /** 在归属客户端离线消息列表中的下标，用于单条删除 */
  index: number;
  topic: string;
  /** Base64 编码的消息载荷 */
  payload: string;
  encoding: 'plain' | 'base64' | 'hex';
  qos: number;
  retain: boolean;
  /** 存储时间，毫秒时间戳 */
  timestamp: number;
  /** 过期时间 = 存储时间 + 有效期，无有效期时为 null */
  expiryTime?: number | null;
  payloadFormatIndicator?: boolean;
  messageExpiryInterval?: number;
  contentType?: string;
  responseTopic?: string;
  correlationData?: string;
  userProperties?: { key: string; value: string }[];
}

export interface BrokerStats {
  version: string;
  uptime: number;
  clientsConnected: number;
  clientsMaximum: number;
  messagesReceived: number;
  messagesSent: number;
  bytesReceived: number;
  bytesSent: number;
  retainedMessages: number;
  subscriptionsCount: number;
  bytesPerSecond: number;
}

export type MQTTVersion = '3.0' | '3.1.1' | '5.0';

export interface DashboardStats {
  totalUsers: number;
  totalClients: number;
  totalSubscriptions: number;
  totalRetainedMessages: number;
  totalOfflineMessages: number;
  messagesPerSecond: number;
  bytesPerSecond: number;
}

export interface ClusterNode {
  id: string;
  nodeId: string;
  ip: string;
  port: number;
  role: 'keeper' | 'worker';
  status: 'online' | 'offline' | 'joining' | 'leaving';
  joinedAt: string;
  lastHeartbeat: string;
  cpuUsage: number;
  memoryUsage: number;
  connections: number;
  messagesPerSecond: number;
}

export interface SubscriptionDetail {
  id: string;
  clientId: string;
  topic: string;
  qos: number;
  options: {
    noLocal?: boolean;
    retainAsPublished?: boolean;
    retainHandling?: number;
  };
  subscribedAt: string;
}

/** 与后端 SubscriptionVO 对齐（subscriptionCache 中的真实订阅，无订阅时间字段） */
export interface SubscriptionVO {
  /** 唯一键 clientId:topic */
  id: string;
  clientId: string;
  topic: string;
  qos: number;
  /** 持有该订阅连接的集群节点 */
  brokerId?: string;
  noLocal?: boolean;
  retainAsPublished?: boolean;
  retainHandling?: number;
  subscriptionIdentifier?: number;
  userProperties?: Record<string, string>;
  /** 该订阅的累计消息与流量统计（累计持久化于 COLD 区） */
  metrics?: {
    inbound: {
      totalMessages: number;
      totalBytes: number;
      messagesPerSec: number;
      bytesPerSec: number;
    };
    outbound: {
      totalMessages: number;
      totalBytes: number;
      messagesPerSec: number;
      bytesPerSec: number;
      qos0Messages: number;
      qos1Messages: number;
      qos2Messages: number;
    };
  };
}

export interface ClientDetail {
  id: string;
  clientId: string;
  node: string;
  version: string;
  status: 'online' | 'offline';
  cleanStart: boolean;
  keepalive: number;
  connectedAt: string;
  disconnectedAt?: string;
  lastSeen?: string;
  connectionDuration: number;
  messagesPerSecond: number;
  connectionProps?: {
    sessionExpiryInterval: number;
    receiveMaximum: number;
    maximumPacketSize: number;
    topicAliasMaximum: number;
    requestResponseInfo: boolean;
    requestProblemInfo: boolean;
    retainAvailable: boolean;
    wildcardSubscriptionAvailable: boolean;
    sharedSubscriptionAvailable: boolean;
    subscriptionIdentifierAvailable: boolean;
    userProperties?: { key: string; value: string }[];
  };
  willMessage?: {
    topic: string;
    payload: string;
    qos: number;
    retain: boolean;
    payloadFormatIndicator: boolean;
    willDelayInterval: number;
    messageExpiryInterval: number;
    contentType?: string;
    responseTopic?: string;
    correlationData?: string;
    userProperties?: { key: string; value: string }[];
  };
}

export type BridgeType = 'mqtt' | 'kafka' | 'rabbitmq' | 'rocketmq' | 'mysql' | 'postgresql' | 'redis' | 'websocket';
export type BridgeDirection = 'SINK' | 'SOURCE';

export interface BridgeCapability {
  label: string;
  directions: BridgeDirection[];
  implemented: boolean;
  configFields: { key: string; label: string; secret: string; options?: string }[];
}

export type BridgeCapabilities = Record<BridgeType, BridgeCapability>;

export interface BridgeConfig {
  id: string;
  name: string;
  type: BridgeType;
  enabled: boolean;
  config: Record<string, string>;
  /** 服务内部决策的执行节点，页面只读展示 */
  ownerBrokerId?: string;
  implemented: boolean;
  status: string;
  lastError?: string;
  lastConnectedAt?: number;
  success: number;
  failed: number;
  retried: number;
  dropped: number;
  createdAt: number;
  updatedAt: number;
  rules: BridgeRule[];
}

export interface BridgeRule {
  id: string;
  bridgeId: string;
  direction: BridgeDirection;
  enabled: boolean;
  /** SINK：MQTT topicFilter；SOURCE：外部 topic/queue 名 */
  topicFilter: string;
  /** SINK：Kafka topic / PostgreSQL 表名 */
  targetTopic?: string;
  sqlTemplate?: string;
  /** SOURCE：目标 topic 表达式 */
  targetTopicExpr?: string;
  defaultTargetTopic?: string;
  qos: number;
  retain: boolean;
  createdAt: number;
  updatedAt: number;
}

export interface BridgeFormPayload {
  name: string;
  type: BridgeType;
  enabled: boolean;
  config: Record<string, string>;
}

export interface BridgeRuleFormPayload {
  direction: BridgeDirection;
  enabled: boolean;
  topicFilter: string;
  targetTopic?: string;
  sqlTemplate?: string;
  targetTopicExpr?: string;
  defaultTargetTopic?: string;
  qos?: number;
  retain?: boolean;
}

// 与后端 DelayedMessageVO 对齐（时间均为毫秒时间戳，payload 为 Base64）
export interface DelayedMessage {
  /** 定时任务唯一键，删除时使用 */
  timerId: string;
  /** 发布者 clientId */
  clientId: string;
  /** 真实投递 Topic */
  topic: string;
  /** Base64 编码的消息载荷 */
  payload: string;
  encoding: 'plain' | 'base64' | 'hex';
  qos: number;
  retain: boolean;
  /** 发布时间，毫秒时间戳 */
  publishTime: number;
  /** 延时秒数 */
  delaySeconds: number;
  /** 计划发送时间，毫秒时间戳 */
  scheduledTime: number;
  /** 负责执行该任务的集群节点 */
  ownerBrokerId?: string;
  payloadFormatIndicator?: boolean;
  messageExpiryInterval?: number;
  contentType?: string;
  responseTopic?: string;
  correlationData?: string;
  userProperties?: { key: string; value: string }[];
}

export type BlacklistType = 'clientId' | 'ip';

export interface BlacklistItem {
  id: string;
  type: BlacklistType;
  value: string;
  reason?: string;
  duration: number;
  isPermanent: boolean;
  createdAt: string;
  expiresAt?: string;
  createdBy?: string;
}
