import SparkMD5 from 'spark-md5';
import type { MQTTUser, ClientSession, ClientSessionDetail, RetainedMessage, OfflineMessage, DelayedMessage, SubscriptionVO, TopicNode, BridgeCapabilities, BridgeConfig, BridgeFormPayload, BridgeRule, BridgeRuleFormPayload } from '../types/mqtt';

const API_BASE = '/jmqtt-api';

function md5(str: string): string {
  return SparkMD5.hash(str);
}

async function request<T>(path: string, options: RequestInit = {}): Promise<T> {
  const res = await fetch(API_BASE + path, {
    ...options,
    credentials: 'include',
    headers: {
      'Content-Type': 'application/json',
      ...(options.headers || {})
    }
  });

  const text = await res.text();

  if (!res.ok) {
    let message = `请求失败 (${res.status})`;
    try {
      const err = JSON.parse(text);
      if (err.detail) message = err.detail;
      else if (err.message) message = err.message;
    } catch {
      if (text) message = text;
    }
    throw new Error(message);
  }

  if (!text) return undefined as T;
  return JSON.parse(text) as T;
}

export interface UserInfo {
  username: string;
  nickname: string;
  token: string;
  superuser: boolean;
}

export async function login(username: string, password: string): Promise<UserInfo> {
  return request<UserInfo>('/login', {
    method: 'POST',
    body: JSON.stringify({ username, password: md5(password) })
  });
}

export async function getMe(): Promise<UserInfo> {
  return request<UserInfo>('/me');
}

export async function logout(): Promise<void> {
  await request<string>('/logout', { method: 'POST' });
}

export interface UserCreatePayload {
  username: string;
  password: string;
  superuser: boolean;
  remark?: string;
}

export interface UserUpdatePayload {
  password?: string;
  superuser?: boolean;
  enabled?: boolean;
  remark?: string;
}

/** 通用分页响应结构，与后端 PageResult 对齐 */
export interface PageResult<T> {
  list: T[];
  total: number;
  page: number;
  pageSize: number;
  totalPages: number;
}

export interface UserListParams {
  page?: number;
  pageSize?: number;
  keyword?: string;
}

export async function getUsers(params: UserListParams = {}): Promise<PageResult<MQTTUser>> {
  const query = new URLSearchParams();
  if (params.page != null) query.set('page', String(params.page));
  if (params.pageSize != null) query.set('pageSize', String(params.pageSize));
  if (params.keyword) query.set('keyword', params.keyword);
  const qs = query.toString();
  return request<PageResult<MQTTUser>>('/users' + (qs ? `?${qs}` : ''));
}

export async function createUser(payload: UserCreatePayload): Promise<MQTTUser> {
  return request<MQTTUser>('/users', {
    method: 'POST',
    body: JSON.stringify(payload)
  });
}

export async function updateUser(username: string, payload: UserUpdatePayload): Promise<MQTTUser> {
  return request<MQTTUser>('/users/' + encodeURIComponent(username), {
    method: 'PUT',
    body: JSON.stringify(payload)
  });
}

export async function deleteUser(username: string): Promise<void> {
  await request<void>('/users/' + encodeURIComponent(username), { method: 'DELETE' });
}

/** 启用/禁用用户 */
export async function setUserEnabled(username: string, enabled: boolean): Promise<MQTTUser> {
  return request<MQTTUser>('/users/' + encodeURIComponent(username) + '/enabled', {
    method: 'PATCH',
    body: JSON.stringify({ enabled })
  });
}

export interface ClientListParams {
  page?: number;
  pageSize?: number;
  /** 客户端ID 或用户名模糊匹配 */
  keyword?: string;
  /** 协议版本精确匹配：3.1 / 3.1.1 / 5.0 */
  protocolVersion?: string;
}

export async function getClients(params: ClientListParams = {}): Promise<PageResult<ClientSession>> {
  const query = new URLSearchParams();
  if (params.page != null) query.set('page', String(params.page));
  if (params.pageSize != null) query.set('pageSize', String(params.pageSize));
  if (params.keyword) query.set('keyword', params.keyword);
  if (params.protocolVersion) query.set('protocolVersion', params.protocolVersion);
  const qs = query.toString();
  return request<PageResult<ClientSession>>('/clients' + (qs ? `?${qs}` : ''));
}

/** 客户端会话详情 */
export async function getClientDetail(clientId: string): Promise<ClientSessionDetail> {
  return request<ClientSessionDetail>('/clients/' + encodeURIComponent(clientId));
}

/** 断开客户端当前连接（仅超级用户） */
export async function disconnectClient(clientId: string): Promise<void> {
  await request<void>('/clients/' + encodeURIComponent(clientId) + '/disconnect', { method: 'POST' });
}

export interface CleanExpiredResult {
  deleted: number;
  clientIds?: string[];
}

/** 删除单个客户端会话（在线客户端先断连，仅超级用户） */
export async function deleteClient(clientId: string): Promise<CleanExpiredResult> {
  return request<CleanExpiredResult>('/clients/' + encodeURIComponent(clientId), { method: 'DELETE' });
}

/** 一键清理全集群所有已过期客户端会话（仅超级用户） */
export async function cleanExpiredClients(): Promise<CleanExpiredResult> {
  return request<CleanExpiredResult>('/clients/clean-expired', { method: 'POST' });
}

export interface RetainedMessageListParams {
  page?: number;
  pageSize?: number;
  /** Topic 模糊匹配 */
  topic?: string;
  /** 发布者 clientId 模糊匹配 */
  clientId?: string;
}

export interface RetainedMessagePayload {
  topic: string;
  /** Base64 编码后的消息载荷 */
  payload: string;
  encoding: 'plain' | 'base64' | 'hex';
  qos: number;
}

/** 保留消息列表（所有登录用户可查看） */
export async function getRetainedMessages(params: RetainedMessageListParams = {}): Promise<PageResult<RetainedMessage>> {
  const query = new URLSearchParams();
  if (params.page != null) query.set('page', String(params.page));
  if (params.pageSize != null) query.set('pageSize', String(params.pageSize));
  if (params.topic) query.set('topic', params.topic);
  if (params.clientId) query.set('clientId', params.clientId);
  const qs = query.toString();
  return request<PageResult<RetainedMessage>>('/retained-messages' + (qs ? `?${qs}` : ''));
}

/** 发布保留消息（仅超级用户） */
export async function publishRetainedMessage(payload: RetainedMessagePayload): Promise<void> {
  await request<void>('/retained-messages', {
    method: 'POST',
    body: JSON.stringify(payload)
  });
}

/** 删除保留消息（仅超级用户） */
export async function deleteRetainedMessage(topic: string): Promise<void> {
  await request<void>('/retained-messages?topic=' + encodeURIComponent(topic), { method: 'DELETE' });
}

export interface OfflineMessageListParams {
  page?: number;
  pageSize?: number;
  /** 归属客户端 clientId 模糊匹配 */
  clientId?: string;
  /** Topic 模糊匹配 */
  topic?: string;
}

/** 离线消息列表（所有登录用户可查看） */
export async function getOfflineMessages(params: OfflineMessageListParams = {}): Promise<PageResult<OfflineMessage>> {
  const query = new URLSearchParams();
  if (params.page != null) query.set('page', String(params.page));
  if (params.pageSize != null) query.set('pageSize', String(params.pageSize));
  if (params.clientId) query.set('clientId', params.clientId);
  if (params.topic) query.set('topic', params.topic);
  const qs = query.toString();
  return request<PageResult<OfflineMessage>>('/offline-messages' + (qs ? `?${qs}` : ''));
}

/** 删除单条离线消息（仅超级用户） */
export async function deleteOfflineMessage(clientId: string, index: number): Promise<void> {
  await request<void>('/offline-messages?clientId=' + encodeURIComponent(clientId) + '&index=' + index, { method: 'DELETE' });
}

/** 清空某个客户端的全部离线消息（仅超级用户） */
export async function clearOfflineMessages(clientId: string): Promise<void> {
  await request<void>('/offline-messages?clientId=' + encodeURIComponent(clientId), { method: 'DELETE' });
}

export interface DelayedMessageListParams {
  page?: number;
  pageSize?: number;
  /** 发布者 clientId 模糊匹配 */
  clientId?: string;
  /** Topic 模糊匹配 */
  topic?: string;
}

/** 延时消息列表（所有登录用户可查看） */
export async function getDelayedMessages(params: DelayedMessageListParams = {}): Promise<PageResult<DelayedMessage>> {
  const query = new URLSearchParams();
  if (params.page != null) query.set('page', String(params.page));
  if (params.pageSize != null) query.set('pageSize', String(params.pageSize));
  if (params.clientId) query.set('clientId', params.clientId);
  if (params.topic) query.set('topic', params.topic);
  const qs = query.toString();
  return request<PageResult<DelayedMessage>>('/delayed-messages' + (qs ? `?${qs}` : ''));
}

/** 删除（取消）一条延时消息（仅超级用户） */
export async function deleteDelayedMessage(timerId: string): Promise<void> {
  await request<void>('/delayed-messages?timerId=' + encodeURIComponent(timerId), { method: 'DELETE' });
}

export interface SubscriptionListParams {
  page?: number;
  pageSize?: number;
  /** 客户端ID 模糊匹配 */
  clientId?: string;
  /** Topic 模糊匹配 */
  topic?: string;
  /** QoS 精确匹配 */
  qos?: number;
}

/** 订阅列表（所有登录用户可查看） */
export async function getSubscriptions(params: SubscriptionListParams = {}): Promise<PageResult<SubscriptionVO>> {
  const query = new URLSearchParams();
  if (params.page != null) query.set('page', String(params.page));
  if (params.pageSize != null) query.set('pageSize', String(params.pageSize));
  if (params.clientId) query.set('clientId', params.clientId);
  if (params.topic) query.set('topic', params.topic);
  if (params.qos != null) query.set('qos', String(params.qos));
  const qs = query.toString();
  return request<PageResult<SubscriptionVO>>('/subscriptions' + (qs ? `?${qs}` : ''));
}

/** 订阅树按层懒加载：path 为空返回根节点的直接子节点 */
export async function getSubscriptionTreeChildren(path?: string): Promise<TopicNode[]> {
  const qs = path ? '?path=' + encodeURIComponent(path) : '';
  return request<TopicNode[]>('/subscriptions/tree/children' + qs);
}

/** 启动期只读配置（需修改 jmqtt.yml 并重启） */
export interface BrokerStartupConfig {
  builtinUser: string;
  builtinPasswordConfigured: boolean;
  regions: {
    name: string;
    maxSizeMb: number;
    persistenceEnabled: boolean;
    evictionMode: string;
    walMode: string;
  }[];
}

/** MQTT Broker 在线生效配置（与后端 BrokerConfigVO 对齐） */
export interface BrokerConfigVO {
  anonymous: boolean;
  maximumQos: number;
  /** 最大报文大小（字节） */
  maximumPacketSize: number;
  receiveMaximum: number;
  topicAliasMaximum: number;
  enableDownTopicAlias: boolean;
  /** 会话过期间隔（秒） */
  defaultSessionTimeout: number;
  useServerKeepalive: boolean;
  defaultKeepalive: number;
  connectConcurrency: number;
  clientIdPrefix: string;
  maxOfflineMsgNum: number;
  wildcardSubscriptionAvailable: boolean;
  subscriptionIdentifierAvailable: boolean;
  sharedSubscriptionAvailable: boolean;
  retainAvailable: boolean;
  /** 单客户端最大订阅数 */
  maxSubscriptionsPerClient: number;
  /** 订阅主题最大层级数 */
  maxSubscriptionLevel: number;
  enableDelayPub: boolean;
  maxDelayPubConcurrency: number;
  /** ACL 未命中规则时的默认策略 */
  aclDefaultAllow: boolean;
  scramSupportedMechanisms: string[];
  scramAuthTimeoutSec: number;
  scramIterations: number;
  scramSaltLength: number;
  scramMaxAttempts: number;
  /** 外部 HTTP 认证配置 */
  externalAuth: ExternalAuthVO;
  /** 消息统计配置 */
  metrics: MetricsConfigVO;
  /** Netty 动态连接参数（集群同步，对新连接立即生效） */
  nettyNoDelay: boolean;
  nettySoKeepAlive: boolean;
  nettyTcpSndBuf: number;
  nettyTcpRcvBuf: number;
  nettyPooledByteBufAllocatorEnable: boolean;
  /** Netty 端口与启动期参数（节点级只读） */
  nettyStartupConfig: BrokerNettyStartupConfig;
  startupConfig: BrokerStartupConfig;
  /** 集群节点级启动参数（只读） */
  clusterConfig: BrokerClusterInfo;
}

export interface BrokerClusterInfo {
  currentNodeName: string;
  role: string;
  localAddress: string;
  port: number;
  communicationPort: number;
  localPortRange: number;
  communicationPortRange: number;
  advertisedAddress: string | null;
  advertisedPort: number;
  advertisedCommunicationPort: number;
  seedNodes: string[];
  nodeStoragePath: string;
  igniteLogEnabled: boolean;
  cleanStorageOnStart: boolean;
}

export interface BrokerNettyStartupConfig {
  enableTcp: boolean;
  tcpPort: number;
  enableWebsocket: boolean;
  websocketPort: number;
  enableSslTcp: boolean;
  sslTcpPort: number;
  enableSslWebsocket: boolean;
  sslWebsocketPort: number;
  enableQuic: boolean;
  quicPort: number;
  quicMaxStreams: number;
  quicMaxStreamData: number;
  tcpBackLog: number;
  useEpoll: boolean;
}

export interface MetricsConfigVO {
  enabled: boolean;
  persist: boolean;
  tickIntervalSec: number;
  flushIntervalSec: number;
  historySeconds: number;
  clientTtlSec: number;
  subscriptionTtlSec: number;
  maxTrackedClients: number;
  maxTrackedSubscriptions: number;
  includeResendInDownlink: boolean;
}

export interface MetricsConfigForm {
  enabled?: boolean;
  persist?: boolean;
  tickIntervalSec?: number;
  flushIntervalSec?: number;
  historySeconds?: number;
  clientTtlSec?: number;
  subscriptionTtlSec?: number;
  maxTrackedClients?: number;
  maxTrackedSubscriptions?: number;
  includeResendInDownlink?: boolean;
}

export interface ExternalAuthHeaderVO {
  name: string;
  value: string;
  configured: boolean;
}

export interface ExternalAuthVO {
  enabled: boolean;
  url: string;
  mode: 'APPEND' | 'REPLACE';
  failPolicy: 'DENY' | 'ALLOW';
  headers: ExternalAuthHeaderVO[];
  bodyTemplate: string;
  connectTimeoutMs: number;
  responseTimeoutMs: number;
  leaseTimeoutMs: number;
  retries: number;
  poolMaxTotal: number;
  poolMaxPerRoute: number;
  idleTimeoutMs: number;
  maxConnLifeMs: number;
  validateAfterInactivityMs: number;
  tlsInsecureSkipVerify: boolean;
  cacheEnabled: boolean;
  cacheSuccessTtlSec: number;
  cacheDenyTtlSec: number;
  cacheMaxSize: number;
}

export interface ExternalAuthHeaderForm {
  name: string;
  value: string;
}

export interface ExternalAuthForm {
  enabled?: boolean;
  url?: string;
  mode?: 'APPEND' | 'REPLACE';
  failPolicy?: 'DENY' | 'ALLOW';
  headers?: ExternalAuthHeaderForm[];
  bodyTemplate?: string;
  connectTimeoutMs?: number;
  responseTimeoutMs?: number;
  leaseTimeoutMs?: number;
  retries?: number;
  poolMaxTotal?: number;
  poolMaxPerRoute?: number;
  idleTimeoutMs?: number;
  maxConnLifeMs?: number;
  validateAfterInactivityMs?: number;
  tlsInsecureSkipVerify?: boolean;
  cacheEnabled?: boolean;
  cacheSuccessTtlSec?: number;
  cacheDenyTtlSec?: number;
  cacheMaxSize?: number;
}

export interface ExternalAuthDecision {
  allowed: boolean;
  skipped: boolean;
  cacheable: boolean;
  fromCache: boolean;
  reason: string;
  message: string;
  responsePreview: string;
  httpStatus: number;
  elapsedMs: number;
  renderedBody: string;
}

export interface ExternalAuthStats {
  total: number;
  allow: number;
  deny: number;
  error: number;
  timeout: number;
  cacheHit: number;
  cacheMiss: number;
  cacheSize: number;
  poolActive: number;
  poolAvailable: number;
  poolPending: number;
}

export interface ExternalAuthTestForm {
  clientId?: string;
  username?: string;
  password?: string;
  remoteIp?: string;
  protocolVersion?: number;
  cleanStart?: boolean;
  keepAlive?: number;
  externalAuth?: ExternalAuthForm;
}

/** 仅提交变更字段，null/undefined 表示不修改 */
export type BrokerConfigForm = Partial<Omit<BrokerConfigVO,
  'startupConfig' | 'nettyStartupConfig' | 'clusterConfig' | 'scramIterations' | 'scramSaltLength' | 'scramMaxAttempts' | 'externalAuth' | 'metrics'>> & {
  externalAuth?: ExternalAuthForm;
  metrics?: MetricsConfigForm;
};

/** 获取当前集群生效的 MQTT 配置（所有登录用户可查看） */
export async function getBrokerConfig(): Promise<BrokerConfigVO> {
  return request<BrokerConfigVO>('/broker-config');
}

/** 更新 MQTT 配置并同步到集群全部节点（仅超级用户） */
export async function updateBrokerConfig(payload: BrokerConfigForm): Promise<BrokerConfigVO> {
  return request<BrokerConfigVO>('/broker-config', {
    method: 'PUT',
    body: JSON.stringify(payload)
  });
}

/** 测试外部 HTTP 认证（使用表单配置，不落库，仅超级用户） */
export async function testExternalAuth(payload: ExternalAuthTestForm): Promise<ExternalAuthDecision> {
  return request<ExternalAuthDecision>('/broker-config/external-auth/test', {
    method: 'POST',
    body: JSON.stringify(payload)
  });
}

/** 清空本节点外部认证缓存（仅超级用户） */
export async function clearExternalAuthCache(): Promise<ExternalAuthStats> {
  return request<ExternalAuthStats>('/broker-config/external-auth/cache/clear', {
    method: 'POST'
  });
}

/** 获取外部 HTTP 认证调用与缓存统计 */
export async function getExternalAuthStats(): Promise<ExternalAuthStats> {
  return request<ExternalAuthStats>('/broker-config/external-auth/stats');
}

/** ACL 规则 */
export interface AclRuleVO {
  id: string;
  principalType: 'USERNAME' | 'CLIENT_ID';
  principal: string;
  action: 'CONNECT' | 'PUBLISH' | 'SUBSCRIBE';
  topicFilter: string | null;
  effect: 'ALLOW' | 'DENY';
  priority: number;
  enabled: boolean;
  remark: string | null;
  createTime: number;
  updateTime: number;
}

export type AclRulePayload = Omit<AclRuleVO, 'id' | 'createTime' | 'updateTime'>;

export interface AclRuleListParams {
  page?: number;
  pageSize?: number;
  keyword?: string;
  principalType?: string;
  action?: string;
}

export async function getAclRules(params: AclRuleListParams = {}): Promise<PageResult<AclRuleVO>> {
  const query = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') query.set(k, String(v));
  });
  const qs = query.toString();
  return request<PageResult<AclRuleVO>>('/acl-rules' + (qs ? '?' + qs : ''));
}

export async function createAclRule(payload: AclRulePayload): Promise<AclRuleVO> {
  return request<AclRuleVO>('/acl-rules', {
    method: 'POST',
    body: JSON.stringify(payload)
  });
}

export async function updateAclRule(id: string, payload: AclRulePayload): Promise<AclRuleVO> {
  return request<AclRuleVO>('/acl-rules/' + encodeURIComponent(id), {
    method: 'PUT',
    body: JSON.stringify(payload)
  });
}

export async function deleteAclRule(id: string): Promise<void> {
  return request<void>('/acl-rules/' + encodeURIComponent(id), { method: 'DELETE' });
}

export async function setAclRuleEnabled(id: string, enabled: boolean): Promise<AclRuleVO> {
  return request<AclRuleVO>('/acl-rules/' + encodeURIComponent(id) + '/enabled', {
    method: 'PATCH',
    body: JSON.stringify({ enabled })
  });
}

/** 黑名单规则 */
export interface BlacklistEntryVO {
  id: string;
  type: 'CLIENT_ID' | 'USERNAME' | 'IP';
  value: string;
  enabled: boolean;
  /** 过期时间戳（毫秒），0 表示永久 */
  expireAt: number;
  reason: string | null;
  createdBy: string | null;
  updatedBy: string | null;
  createTime: number;
  updateTime: number;
  status: 'active' | 'disabled' | 'expired';
}

export type BlacklistEntryPayload = Omit<BlacklistEntryVO, 'id' | 'createTime' | 'updateTime' | 'createdBy' | 'updatedBy' | 'status'>;

export interface BlacklistListParams {
  page?: number;
  pageSize?: number;
  keyword?: string;
  type?: string;
  status?: string;
}

export async function getBlacklistEntries(params: BlacklistListParams = {}): Promise<PageResult<BlacklistEntryVO>> {
  const query = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') query.set(k, String(v));
  });
  const qs = query.toString();
  return request<PageResult<BlacklistEntryVO>>('/blacklist' + (qs ? '?' + qs : ''));
}

export async function createBlacklistEntry(payload: BlacklistEntryPayload): Promise<BlacklistEntryVO> {
  return request<BlacklistEntryVO>('/blacklist', {
    method: 'POST',
    body: JSON.stringify(payload)
  });
}

export async function updateBlacklistEntry(id: string, payload: BlacklistEntryPayload): Promise<BlacklistEntryVO> {
  return request<BlacklistEntryVO>('/blacklist/' + encodeURIComponent(id), {
    method: 'PUT',
    body: JSON.stringify(payload)
  });
}

export async function deleteBlacklistEntry(id: string): Promise<void> {
  return request<void>('/blacklist/' + encodeURIComponent(id), { method: 'DELETE' });
}

export async function setBlacklistEntryEnabled(id: string, enabled: boolean): Promise<BlacklistEntryVO> {
  return request<BlacklistEntryVO>('/blacklist/' + encodeURIComponent(id) + '/enabled', {
    method: 'PATCH',
    body: JSON.stringify({ enabled })
  });
}

/** 集群巡检：概要 / 节点 / 缓存监控 */
export interface ClusterSummaryVO {
  clusterState: string;
  nodeCount: number;
  keeperCount: number;
  workerCount: number;
  baselineNodeCount: number;
  onlineConnections: number;
  totalSubscriptions: number;
  cacheCount: number;
  localBrokerId: string | null;
}

export interface ClusterNodeVO {
  brokerId: string;
  nodeUuid: string | null;
  role: string;
  addresses: string[];
  hostNames: string[];
  version: string | null;
  /** Ignite 节点 CPU 负载 0~1 */
  cpuLoad: number;
  heapUsed: number;
  heapMax: number;
  /** JVM 堆内存使用百分比 0~100 */
  heapUsagePercent: number;
  upTimeMs: number;
  startTime: number;
  threadCount: number;
  totalCpus: number;
  activeJobs: number;
  onlineConnections: number;
  subscriptionCount: number;
  inBaseline: boolean;
  local: boolean;
}

export interface ClusterNodeDetailVO extends ClusterNodeVO {
  /** 仅本节点返回启动期集群配置快照 */
  localConfig: Record<string, unknown> | null;
}

export interface ClusterCacheVO {
  name: string;
  cacheMode: string | null;
  atomicityMode: string | null;
  backups: number;
  dataRegionName: string | null;
  size: number;
  heapEntriesCount: number;
  offHeapEntriesCount: number;
  cacheGets: number;
  cachePuts: number;
  cacheRemovals: number;
  cacheHits: number;
  cacheMisses: number;
  hitPercent: number | null;
  averageGetTime: number;
}

export function getClusterSummary(): Promise<ClusterSummaryVO> {
  return request<ClusterSummaryVO>('/cluster/summary');
}

export function getClusterNodes(): Promise<ClusterNodeVO[]> {
  return request<ClusterNodeVO[]>('/cluster/nodes');
}

export function getClusterNodeDetail(brokerId: string): Promise<ClusterNodeDetailVO> {
  return request<ClusterNodeDetailVO>('/cluster/nodes/' + encodeURIComponent(brokerId));
}

export function getClusterCaches(): Promise<ClusterCacheVO[]> {
  return request<ClusterCacheVO[]>('/cluster/caches');
}

/** 消息统计：节点/集群/客户端/订阅的累计消息、累计流量与速率 */
export interface MetricsCounterVO {
  totalMessages: number;
  totalBytes: number;
  messagesPerSec: number;
  bytesPerSec: number;
  qos0Messages: number;
  qos1Messages: number;
  qos2Messages: number;
  qos0Rate: number;
  qos1Rate: number;
  qos2Rate: number;
  dupInboundMessages: number;
  dupInboundBytes: number;
  offlineEnqueued: number;
  resendMessages: number;
  resendBytes: number;
}

export interface MetricsDirectionVO {
  inbound: MetricsCounterVO;
  outbound: MetricsCounterVO;
}

export interface MetricsTrendPointVO {
  inboundMessagesPerSec: number;
  inboundBytesPerSec: number;
  outboundMessagesPerSec: number;
  outboundBytesPerSec: number;
}

export interface MetricsOverviewVO {
  scope: 'cluster' | 'local';
  onlineNodes: number;
  total: MetricsDirectionVO;
  trends: MetricsTrendPointVO[];
}

export interface MetricsNodeVO {
  brokerId: string;
  online: boolean;
  local: boolean;
  metrics: MetricsDirectionVO;
}

export interface MetricsNodeDetailVO {
  metrics: MetricsNodeVO;
  trends: MetricsTrendPointVO[];
}

export interface MetricsClientVO {
  clientId: string;
  onlineNodes: number;
  metrics: MetricsDirectionVO;
}

export interface MetricsSubscriptionVO {
  clientId: string;
  topic: string;
  onlineNodes: number;
  metrics: MetricsDirectionVO;
}

export interface MetricsPageResult<T> {
  items: T[];
  total: number;
  page: number;
  pageSize: number;
}

export interface MetricsClientsParams {
  page?: number;
  pageSize?: number;
  keyword?: string;
  sortBy?: string;
}

export interface MetricsSubscriptionsParams {
  page?: number;
  pageSize?: number;
  clientId?: string;
  topic?: string;
  sortBy?: string;
}

export function getMetricsOverview(scope: 'cluster' | 'local' = 'cluster'): Promise<MetricsOverviewVO> {
  return request<MetricsOverviewVO>('/metrics/overview?scope=' + scope);
}

export function getMetricsNodes(): Promise<MetricsNodeVO[]> {
  return request<MetricsNodeVO[]>('/metrics/nodes');
}

export function getMetricsNodeDetail(brokerId: string): Promise<MetricsNodeDetailVO> {
  return request<MetricsNodeDetailVO>('/metrics/nodes/' + encodeURIComponent(brokerId));
}

export function getMetricsClients(params: MetricsClientsParams = {}): Promise<MetricsPageResult<MetricsClientVO>> {
  const query = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') query.set(k, String(v));
  });
  const qs = query.toString();
  return request<MetricsPageResult<MetricsClientVO>>('/metrics/clients' + (qs ? '?' + qs : ''));
}

export function getMetricsClientDetail(clientId: string): Promise<MetricsClientVO> {
  return request<MetricsClientVO>('/metrics/clients/' + encodeURIComponent(clientId));
}

export function getMetricsSubscriptions(params: MetricsSubscriptionsParams = {}): Promise<MetricsPageResult<MetricsSubscriptionVO>> {
  const query = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') query.set(k, String(v));
  });
  const qs = query.toString();
  return request<MetricsPageResult<MetricsSubscriptionVO>>('/metrics/subscriptions' + (qs ? '?' + qs : ''));
}

export function resetMetrics(scope: 'cluster' | 'local' = 'cluster'): Promise<{ success: boolean; scope: string }> {
  return request<{ success: boolean; scope: string }>('/metrics/reset?scope=' + scope, { method: 'POST' });
}

// ---------------- 数据桥接 ----------------

export function getBridgeCapabilities(): Promise<BridgeCapabilities> {
  return request<BridgeCapabilities>('/bridges/capabilities');
}

export function getBridges(): Promise<BridgeConfig[]> {
  return request<BridgeConfig[]>('/bridges');
}

export function createBridge(payload: BridgeFormPayload): Promise<BridgeConfig> {
  return request<BridgeConfig>('/bridges', { method: 'POST', body: JSON.stringify(payload) });
}

export function updateBridge(id: string, payload: BridgeFormPayload): Promise<BridgeConfig> {
  return request<BridgeConfig>('/bridges/' + encodeURIComponent(id), {
    method: 'PUT', body: JSON.stringify(payload)
  });
}

export function setBridgeEnabled(id: string, enabled: boolean): Promise<BridgeConfig> {
  return request<BridgeConfig>('/bridges/' + encodeURIComponent(id) + '/enabled', {
    method: 'PATCH', body: JSON.stringify({ enabled })
  });
}

export function deleteBridge(id: string): Promise<void> {
  return request<void>('/bridges/' + encodeURIComponent(id), { method: 'DELETE' });
}

export function testBridge(id: string): Promise<{ success: boolean; message: string }> {
  return request<{ success: boolean; message: string }>('/bridges/' + encodeURIComponent(id) + '/test', {
    method: 'POST'
  });
}

export function getBridgeRules(id: string): Promise<BridgeRule[]> {
  return request<BridgeRule[]>('/bridges/' + encodeURIComponent(id) + '/rules');
}

export function createBridgeRule(id: string, payload: BridgeRuleFormPayload): Promise<BridgeRule> {
  return request<BridgeRule>('/bridges/' + encodeURIComponent(id) + '/rules', {
    method: 'POST', body: JSON.stringify(payload)
  });
}

export function updateBridgeRule(id: string, ruleId: string, payload: BridgeRuleFormPayload): Promise<BridgeRule> {
  return request<BridgeRule>('/bridges/' + encodeURIComponent(id) + '/rules/' + encodeURIComponent(ruleId), {
    method: 'PUT', body: JSON.stringify(payload)
  });
}

export function setBridgeRuleEnabled(id: string, ruleId: string, enabled: boolean): Promise<BridgeRule> {
  return request<BridgeRule>('/bridges/' + encodeURIComponent(id) + '/rules/' + encodeURIComponent(ruleId) + '/enabled', {
    method: 'PATCH', body: JSON.stringify({ enabled })
  });
}

export function deleteBridgeRule(id: string, ruleId: string): Promise<void> {
  return request<void>('/bridges/' + encodeURIComponent(id) + '/rules/' + encodeURIComponent(ruleId), {
    method: 'DELETE'
  });
}

export function previewBridgeTopic(body: { expr: string; sourceTopic: string; payload: string; qos: number }): Promise<{ ok: boolean; resolved: string }> {
  return request<{ ok: boolean; resolved: string }>('/bridges/topic-preview', {
    method: 'POST', body: JSON.stringify(body)
  });
}
