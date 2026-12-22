import SparkMD5 from 'spark-md5';
import type { MQTTUser, ClientSession, ClientSessionDetail, RetainedMessage, OfflineMessage, DelayedMessage, SubscriptionVO, TopicNode } from '../types/mqtt';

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
  enableDelayPub: boolean;
  maxDelayPubConcurrency: number;
  scramSupportedMechanisms: string[];
  scramAuthTimeoutSec: number;
  /** SCRAM 预留参数（只读展示，当前认证逻辑未读取） */
  scramIterations: number;
  scramSaltLength: number;
  scramMaxAttempts: number;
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

/** 仅提交变更字段，null/undefined 表示不修改 */
export type BrokerConfigForm = Partial<Omit<BrokerConfigVO,
  'startupConfig' | 'nettyStartupConfig' | 'clusterConfig' | 'scramIterations' | 'scramSaltLength' | 'scramMaxAttempts'>>;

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
