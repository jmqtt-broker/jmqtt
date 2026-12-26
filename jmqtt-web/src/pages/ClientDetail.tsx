import React, { useState, useEffect, useCallback } from 'react';
import { useParams, NavLink } from 'react-router-dom';
import { motion, AnimatePresence } from 'framer-motion';
import {
  Wifi, WifiOff, ArrowLeft, Settings, FileText, Power,
  Copy, CheckCircle2, AlertCircle, Info, Bell, RefreshCw, BarChart3
} from 'lucide-react';
import type { ClientSessionDetail, ClientStatus, ClientConnectionProps, ClientWillMessage } from '../types/mqtt';
import { getClientDetail, getMe, disconnectClient, getMetricsClientDetail, type MetricsClientVO } from '../api';

const STATUS_META: Record<ClientStatus, { label: string; badge: string }> = {
  ONLINE: { label: '在线', badge: 'bg-emerald-500/20 text-emerald-400' },
  OFFLINE: { label: '离线', badge: 'bg-amber-500/20 text-amber-400' },
  EXPIRED: { label: '过期', badge: 'bg-slate-700 text-slate-400' }
};

function formatBytes(bytes: number) {
  if (!bytes || bytes <= 0) return '0 B';
  const k = 1024;
  const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
}

function formatDuration(seconds: number) {
  const s = Math.max(0, Math.floor(seconds));
  const days = Math.floor(s / 86400);
  const hours = Math.floor((s % 86400) / 3600);
  const mins = Math.floor((s % 3600) / 60);
  if (days > 0) return `${days}天 ${hours}小时`;
  if (hours > 0) return `${hours}小时 ${mins}分钟`;
  return `${mins}分钟`;
}

function formatTime(ts?: number | null) {
  return ts == null ? '-' : new Date(ts).toLocaleString('zh-CN');
}

export default function ClientDetail() {
  const { clientId } = useParams<{ clientId: string }>();
  const [detail, setDetail] = useState<ClientSessionDetail | null>(null);
  const [metrics, setMetrics] = useState<MetricsClientVO | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [activeTab, setActiveTab] = useState<'overview' | 'connection' | 'will'>('overview');
  const [copiedField, setCopiedField] = useState<string | null>(null);
  const [isSuperuser, setIsSuperuser] = useState<boolean | null>(null);
  const [showDisconnectConfirm, setShowDisconnectConfirm] = useState(false);
  const [disconnecting, setDisconnecting] = useState(false);
  const [disconnectError, setDisconnectError] = useState('');

  const loadDetail = useCallback(async (id: string) => {
    try {
      setLoading(true);
      setError('');
      const [data, metricData] = await Promise.allSettled([
        getClientDetail(id),
        getMetricsClientDetail(id)
      ]);
      if (data.status === 'fulfilled') setDetail(data.value);
      else throw data.reason;
      setMetrics(metricData.status === 'fulfilled' ? metricData.value : null);
    } catch (e) {
      setDetail(null);
      setError(e instanceof Error ? e.message : '加载客户端详情失败');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    if (clientId) {
      loadDetail(clientId);
    }
  }, [clientId, loadDetail]);

  // 消息速率为瞬时值，定时刷新避免详情长时间停留在旧数值
  useEffect(() => {
    if (!clientId) return;
    let active = true;
    const timer = window.setInterval(() => {
      getMetricsClientDetail(clientId)
        .then(v => { if (active) setMetrics(v); })
        .catch(() => { /* 统计服务暂不可用时保留上次数值 */ });
    }, 10_000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [clientId]);

  useEffect(() => {
    getMe().then((me) => setIsSuperuser(!!me.superuser)).catch(() => setIsSuperuser(false));
  }, []);

  const confirmDisconnect = async () => {
    if (!detail) return;
    try {
      setDisconnecting(true);
      setDisconnectError('');
      await disconnectClient(detail.clientId);
      setShowDisconnectConfirm(false);
      // 等待服务端关闭 channel 并落库会话状态后再重新加载详情
      await new Promise((resolve) => setTimeout(resolve, 300));
      await loadDetail(detail.clientId);
    } catch (e) {
      setDisconnectError(e instanceof Error ? e.message : '断开连接失败');
    } finally {
      setDisconnecting(false);
    }
  };

  const copyToClipboard = (text: string, field: string) => {
    navigator.clipboard.writeText(text);
    setCopiedField(field);
    setTimeout(() => setCopiedField(null), 2000);
  };

  if (loading) {
    return (
      <div className="p-6 flex items-center justify-center h-96">
        <div className="animate-spin rounded-full h-8 w-8 border-b-2 border-blue-500"></div>
      </div>
    );
  }

  if (!detail) {
    return (
      <div className="p-6">
        <div className="text-center py-12">
          <AlertCircle className="w-12 h-12 mx-auto mb-3 text-red-400" />
          <p className="text-slate-400">{error || '客户端不存在或已被断开'}</p>
          <NavLink
            to="/monitor/clients"
            className="mt-4 inline-flex items-center gap-2 text-blue-400 hover:text-blue-300"
          >
            <ArrowLeft className="w-4 h-4" />
            返回客户端列表
          </NavLink>
        </div>
      </div>
    );
  }

  const statusMeta = STATUS_META[detail.status] ?? STATUS_META.EXPIRED;
  const isOnline = detail.status === 'ONLINE';
  const connectionDuration = (() => {
    if (detail.onlineTime == null) return null;
    const end = isOnline ? Date.now() : (detail.offlineTime ?? detail.expireTime ?? Date.now());
    return Math.max(0, (end - detail.onlineTime) / 1000);
  })();
  const willMessage = detail.willMessage ?? null;
  const connectionProps = detail.connectionProps ?? null;

  const InfoCard = ({ title, children, className = '' }: { title: string; children: React.ReactNode; className?: string }) => (
    <motion.div
      initial={{ opacity: 0, y: 20 }}
      animate={{ opacity: 1, y: 0 }}
      className={`bg-slate-800 rounded-xl border border-slate-700 ${className}`}
    >
      <div className="p-4 border-b border-slate-700">
        <h3 className="text-white font-medium">{title}</h3>
      </div>
      <div className="p-4">{children}</div>
    </motion.div>
  );

  const InfoItem = ({ label, value, copyable = false, copyValue = '' }: { label: string; value: React.ReactNode; copyable?: boolean; copyValue?: string }) => (
    <div className="flex items-start justify-between py-2 border-b border-slate-700/50 last:border-0">
      <span className="text-slate-400 text-sm">{label}</span>
      <div className="flex items-center gap-2">
        <span className="text-white text-sm font-medium break-all">{value}</span>
        {copyable && (
          <button
            onClick={() => copyToClipboard(copyValue || String(value), label)}
            className="text-slate-500 hover:text-blue-400 transition-colors"
          >
            {copiedField === label ? <CheckCircle2 className="w-4 h-4 text-emerald-400" /> : <Copy className="w-4 h-4" />}
          </button>
        )}
      </div>
    </div>
  );

  return (
    <div className="p-6">
      <div className="mb-6">
        <NavLink
          to="/monitor/clients"
          className="inline-flex items-center gap-2 text-slate-400 hover:text-white transition-colors mb-4"
        >
          <ArrowLeft className="w-4 h-4" />
          返回客户端列表
        </NavLink>

        <div className="flex items-center justify-between">
          <div className="flex items-center gap-4">
            <div className={`w-14 h-14 rounded-xl flex items-center justify-center ${isOnline ? 'bg-emerald-500/20' : 'bg-slate-700'}`}>
              {isOnline ? <Wifi className="w-7 h-7 text-emerald-400" /> : <WifiOff className="w-7 h-7 text-slate-400" />}
            </div>
            <div>
              <h1 className="text-2xl font-bold text-white">{detail.clientId}</h1>
              <div className="flex items-center gap-3 mt-1">
                <span className={`inline-flex items-center gap-1.5 px-3 py-1 rounded-full text-xs font-medium ${statusMeta.badge}`}>
                  {isOnline ? <Wifi className="w-3 h-3" /> : <WifiOff className="w-3 h-3" />}
                  {statusMeta.label}
                </span>
                <span className="text-slate-400 text-sm">{detail.username || '未认证'}</span>
                <span className="text-slate-500 text-sm">|</span>
                <span className="text-slate-400 text-sm">{detail.address || '-'}</span>
              </div>
            </div>
          </div>

          <div className="flex items-center gap-2">
            <button
              onClick={() => loadDetail(detail.clientId)}
              disabled={loading}
              className="flex items-center gap-2 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
            >
              <RefreshCw className={`w-4 h-4 ${loading ? 'animate-spin' : ''}`} />
              刷新
            </button>
            <button
              onClick={() => {
                setDisconnectError('');
                setShowDisconnectConfirm(true);
              }}
              disabled={isSuperuser !== true || !isOnline || disconnecting}
              className="flex items-center gap-2 px-4 py-2 bg-red-500/20 hover:bg-red-500/30 text-red-400 rounded-lg transition-colors disabled:opacity-40 disabled:cursor-not-allowed disabled:hover:bg-red-500/20"
              title={
                isSuperuser !== true
                  ? '仅超级用户可操作'
                  : !isOnline
                    ? '客户端不在线，无法断开'
                    : '断开连接'
              }
            >
              <Power className="w-4 h-4" />
              断开连接
            </button>
          </div>
        </div>
      </div>

      <div className="flex gap-2 mb-6 border-b border-slate-700">
        {[
          { id: 'overview', label: '概览', icon: Info },
          { id: 'connection', label: '连接属性', icon: Settings },
          { id: 'will', label: '遗嘱消息', icon: FileText }
        ].map((tab) => (
          <button
            key={tab.id}
            onClick={() => setActiveTab(tab.id as typeof activeTab)}
            className={`flex items-center gap-2 px-4 py-3 text-sm font-medium transition-colors border-b-2 ${
              activeTab === tab.id
                ? 'text-blue-400 border-blue-400'
                : 'text-slate-400 border-transparent hover:text-white'
            }`}
          >
            <tab.icon className="w-4 h-4" />
            {tab.label}
          </button>
        ))}
      </div>

      {activeTab === 'overview' && (
        <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          <div className="lg:col-span-2 space-y-6">
            <InfoCard title="消息统计（累计持久化于 COLD 区）">
              <div className="grid grid-cols-2 md:grid-cols-3 gap-4">
                <div className="bg-slate-900/50 rounded-lg p-4">
                  <p className="text-slate-400 text-xs mb-1">接收消息（上行）</p>
                  <p className="text-blue-400 text-xl font-bold">{metrics ? metrics.metrics.inbound.totalMessages.toLocaleString('zh-CN') : '0'}</p>
                  <p className="text-slate-500 text-xs">{metrics?.metrics.inbound.messagesPerSec.toLocaleString('zh-CN') ?? '0'}/s</p>
                </div>
                <div className="bg-slate-900/50 rounded-lg p-4">
                  <p className="text-slate-400 text-xs mb-1">发送消息（下行）</p>
                  <p className="text-emerald-400 text-xl font-bold">{metrics ? metrics.metrics.outbound.totalMessages.toLocaleString('zh-CN') : '0'}</p>
                  <p className="text-slate-500 text-xs">{metrics?.metrics.outbound.messagesPerSec.toLocaleString('zh-CN') ?? '0'}/s</p>
                </div>
                <div className="bg-slate-900/50 rounded-lg p-4">
                  <p className="text-slate-400 text-xs mb-1">消息速率（上 + 下）</p>
                  <p className="text-purple-400 text-xl font-bold">
                    {metrics ? (metrics.metrics.inbound.messagesPerSec + metrics.metrics.outbound.messagesPerSec).toLocaleString('zh-CN') : '0'}
                  </p>
                  <p className="text-slate-500 text-xs">msg/s</p>
                </div>
                <div className="bg-slate-900/50 rounded-lg p-4">
                  <p className="text-slate-400 text-xs mb-1">上行累计流量</p>
                  <p className="text-violet-400 text-xl font-bold">{formatBytes(metrics?.metrics.inbound.totalBytes ?? 0)}</p>
                  <p className="text-slate-500 text-xs">当前 {formatBytes(metrics?.metrics.inbound.bytesPerSec ?? 0)}/s</p>
                </div>
                <div className="bg-slate-900/50 rounded-lg p-4">
                  <p className="text-slate-400 text-xs mb-1">下行累计流量</p>
                  <p className="text-amber-400 text-xl font-bold">{formatBytes(metrics?.metrics.outbound.totalBytes ?? 0)}</p>
                  <p className="text-slate-500 text-xs">当前 {formatBytes(metrics?.metrics.outbound.bytesPerSec ?? 0)}/s</p>
                </div>
                <div className="bg-slate-900/50 rounded-lg p-4">
                  <p className="text-slate-400 text-xs mb-1">订阅数</p>
                  <p className="text-amber-400 text-xl font-bold">{detail.subscriptions.length}</p>
                  <p className="text-slate-500 text-xs">活跃订阅</p>
                </div>
              </div>
              <div className="grid grid-cols-1 md:grid-cols-3 gap-4 mt-4 pt-3 border-t border-slate-700/50 text-xs text-slate-400">
                <span className="flex items-center gap-1"><BarChart3 className="w-3.5 h-3.5" />上行 QoS 0/1/2：{metrics?.metrics.inbound.qos0Messages ?? 0} / {metrics?.metrics.inbound.qos1Messages ?? 0} / {metrics?.metrics.inbound.qos2Messages ?? 0}</span>
                <span>下行 QoS 0/1/2：{metrics?.metrics.outbound.qos0Messages ?? 0} / {metrics?.metrics.outbound.qos1Messages ?? 0} / {metrics?.metrics.outbound.qos2Messages ?? 0}</span>
                <span>统计节点数：{metrics?.onlineNodes ?? 0}</span>
              </div>
            </InfoCard>

            <InfoCard title="基本信息">
              <div className="grid grid-cols-2 gap-4">
                <InfoItem label="所属节点" value={detail.brokerId || '-'} />
                <InfoItem label="协议版本" value={`MQTT ${detail.protocolVersion}`} />
                <InfoItem label="Clean Start" value={detail.cleanStart ? '是' : '否'} />
                <InfoItem label="心跳周期" value={detail.keepalive != null ? `${detail.keepalive} 秒` : '-'} />
                <InfoItem label="客户端ID" value={detail.clientId} copyable />
                <InfoItem label="连接地址" value={detail.address || '-'} copyable={!!detail.address} copyValue={detail.address || ''} />
              </div>
            </InfoCard>

            <InfoCard title="时间信息">
              <div className="grid grid-cols-2 gap-4">
                <InfoItem label="上线时间" value={formatTime(detail.onlineTime)} />
                <InfoItem label="离线时间" value={formatTime(detail.offlineTime)} />
                <InfoItem label="过期时间" value={formatTime(detail.expireTime)} />
                <InfoItem
                  label="连接时长"
                  value={connectionDuration != null ? formatDuration(connectionDuration) : '-'}
                />
              </div>
            </InfoCard>

          </div>

          <div className="space-y-6">
            <InfoCard title="订阅列表">
              {detail.subscriptions.length > 0 ? (
                <div className="space-y-2">
                  {detail.subscriptions.map((sub) => (
                    <div
                      key={sub.topic}
                      className="flex items-center justify-between py-2 border-b border-slate-700/50 last:border-0 gap-2"
                    >
                      <span className="text-slate-300 text-sm font-mono break-all">{sub.topic}</span>
                      <span className="px-2 py-0.5 bg-blue-500/20 text-blue-400 rounded text-xs flex-shrink-0">
                        QoS {sub.qos}
                      </span>
                    </div>
                  ))}
                </div>
              ) : (
                <p className="text-slate-500 text-sm">暂无订阅</p>
              )}
            </InfoCard>

            <InfoCard title="客户端属性">
              <div className="space-y-2">
                <div className="flex items-center justify-between py-2">
                  <span className="text-slate-400 text-sm">持久会话</span>
                  <span className={`text-sm ${!detail.cleanStart ? 'text-emerald-400' : 'text-slate-500'}`}>
                    {!detail.cleanStart ? '是' : '否'}
                  </span>
                </div>
                <div className="flex items-center justify-between py-2">
                  <span className="text-slate-400 text-sm">在线状态</span>
                  <span className={`text-sm ${isOnline ? 'text-emerald-400' : 'text-slate-500'}`}>
                    {statusMeta.label}
                  </span>
                </div>
              </div>
            </InfoCard>
          </div>
        </div>
      )}

      {activeTab === 'connection' && (
        connectionProps ? (
          <ConnectionPropsView props={connectionProps} InfoCard={InfoCard} InfoItem={InfoItem} />
        ) : (
          <div className="text-center py-12">
            <Settings className="w-12 h-12 mx-auto mb-3 text-slate-500" />
            <p className="text-slate-400">该客户端未上报 MQTT 5 连接属性</p>
          </div>
        )
      )}

      {activeTab === 'will' && (
        willMessage ? (
          <WillMessageView
            will={willMessage}
            InfoCard={InfoCard}
            InfoItem={InfoItem}
            copiedField={copiedField}
            copyToClipboard={copyToClipboard}
          />
        ) : (
          <div className="text-center py-12">
            <Bell className="w-12 h-12 mx-auto mb-3 text-slate-500" />
            <p className="text-slate-400">此客户端未设置遗嘱消息</p>
          </div>
        )
      )}

      <AnimatePresence>
        {showDisconnectConfirm && (
          <motion.div
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4"
            onClick={() => { if (!disconnecting) setShowDisconnectConfirm(false); }}
          >
            <motion.div
              initial={{ scale: 0.95, opacity: 0 }}
              animate={{ scale: 1, opacity: 1 }}
              exit={{ scale: 0.95, opacity: 0 }}
              className="bg-slate-800 rounded-xl border border-slate-700 max-w-md w-full p-6"
              onClick={(e) => e.stopPropagation()}
            >
              <div className="flex items-center gap-3 mb-4">
                <div className="w-10 h-10 rounded-lg bg-red-500/20 flex items-center justify-center flex-shrink-0">
                  <Power className="w-5 h-5 text-red-400" />
                </div>
                <div>
                  <h3 className="text-lg font-bold text-white">断开连接</h3>
                  <p className="text-slate-400 text-sm">
                    确认断开客户端 <span className="text-white font-mono break-all">{detail.clientId}</span> 的连接？
                  </p>
                </div>
              </div>
              <p className="text-slate-400 text-sm mb-4">
                断开后客户端将立即下线；若该客户端设置了遗嘱消息，将按遗嘱规则发布；Clean Start=false 的持久会话在过期前仍会保留。
              </p>
              {disconnectError && (
                <div className="mb-4 flex items-center gap-2 px-3 py-2 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
                  <AlertCircle className="w-4 h-4 flex-shrink-0" />
                  {disconnectError}
                </div>
              )}
              <div className="flex justify-end gap-2">
                <button
                  onClick={() => setShowDisconnectConfirm(false)}
                  disabled={disconnecting}
                  className="px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
                >
                  取消
                </button>
                <button
                  onClick={confirmDisconnect}
                  disabled={disconnecting}
                  className="px-4 py-2 bg-red-600 hover:bg-red-700 text-white rounded-lg text-sm transition-colors disabled:opacity-50"
                >
                  {disconnecting ? '断开中...' : '确认断开'}
                </button>
              </div>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>
    </div>
  );
}

function ConnectionPropsView({ props, InfoCard, InfoItem }: {
  props: ClientConnectionProps;
  InfoCard: React.ComponentType<{ title: string; children: React.ReactNode; className?: string }>;
  InfoItem: React.ComponentType<{ label: string; value: React.ReactNode; copyable?: boolean; copyValue?: string }>;
}) {
  const yesNo = (b: boolean) => (b ? '是' : '否');
  const onOff = (b: boolean) => (b ? '已启用' : '未启用');
  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
      <InfoCard title="会话配置">
        <div className="space-y-2">
          <InfoItem label="Session 有效期" value={props.sessionExpiryInterval > 0 ? `${props.sessionExpiryInterval} 秒` : '永不过期'} />
          <InfoItem label="最大接收值 (Receive Maximum)" value={props.receiveMaximum} />
          <InfoItem label="最大数据包大小" value={formatBytes(props.maximumPacketSize)} />
          <InfoItem label="主题别名最大值" value={props.topicAliasMaximum} />
        </div>
      </InfoCard>

      <InfoCard title="功能标志">
        <div className="space-y-2">
          <InfoItem label="请求响应信息" value={onOff(props.requestResponseInfo)} />
          <InfoItem label="请求错误信息" value={onOff(props.requestProblemInfo)} />
          <InfoItem label="保留消息可用" value={yesNo(props.retainAvailable)} />
          <InfoItem label="通配符订阅可用" value={yesNo(props.wildcardSubscriptionAvailable)} />
          <InfoItem label="共享订阅可用" value={yesNo(props.sharedSubscriptionAvailable)} />
          <InfoItem label="订阅标识符可用" value={yesNo(props.subscriptionIdentifierAvailable)} />
        </div>
      </InfoCard>

      {props.userProperties && props.userProperties.length > 0 && (
        <InfoCard title="用户属性" className="lg:col-span-2">
          <div className="grid grid-cols-2 gap-4">
            {props.userProperties.map((prop, index) => (
              <div key={`${prop.key}-${index}`} className="flex items-center justify-between py-2 border-b border-slate-700/50">
                <span className="text-slate-400 text-sm">{prop.key}</span>
                <span className="text-white text-sm font-mono">{prop.value}</span>
              </div>
            ))}
          </div>
        </InfoCard>
      )}
    </div>
  );
}

function WillMessageView({ will, InfoCard, InfoItem, copiedField, copyToClipboard }: {
  will: ClientWillMessage;
  InfoCard: React.ComponentType<{ title: string; children: React.ReactNode; className?: string }>;
  InfoItem: React.ComponentType<{ label: string; value: React.ReactNode; copyable?: boolean; copyValue?: string }>;
  copiedField: string | null;
  copyToClipboard: (text: string, field: string) => void;
}) {
  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
      <InfoCard title="遗嘱消息基本信息">
        <div className="space-y-2">
          <InfoItem label="主题" value={will.topic || '-'} copyable={!!will.topic} copyValue={will.topic || ''} />
          <InfoItem label="QoS" value={`QoS ${will.qos}`} />
          <InfoItem label="保留标志" value={will.retain ? '是' : '否'} />
          <InfoItem label="有效载荷指示器" value={will.payloadFormatIndicator ? '是' : '否'} />
        </div>
      </InfoCard>

      <InfoCard title="遗嘱消息时间配置">
        <div className="space-y-2">
          <InfoItem label="延迟时间" value={`${will.willDelayInterval} 秒`} />
          <InfoItem
            label="消息过期时间"
            value={will.messageExpiryInterval > 0 ? `${will.messageExpiryInterval} 秒` : '永不过期'}
          />
          <InfoItem label="内容类型" value={will.contentType || 'application/octet-stream'} />
          <InfoItem label="响应主题" value={will.responseTopic || '-'} />
        </div>
      </InfoCard>

      <InfoCard title="遗嘱消息内容" className="lg:col-span-2">
        <div className="bg-slate-900/50 rounded-lg p-4">
          <div className="flex items-center justify-between mb-3">
            <span className="text-slate-400 text-sm">消息内容</span>
            <button
              onClick={() => copyToClipboard(will.payload, 'payload')}
              className="text-slate-500 hover:text-blue-400 transition-colors"
            >
              {copiedField === 'payload' ? <CheckCircle2 className="w-4 h-4 text-emerald-400" /> : <Copy className="w-4 h-4" />}
            </button>
          </div>
          <pre className="text-slate-300 text-sm font-mono whitespace-pre-wrap break-all">
            {will.payload}
          </pre>
        </div>
        {will.correlationData && (
          <div className="mt-4 bg-slate-900/50 rounded-lg p-4">
            <div className="flex items-center justify-between mb-3">
              <span className="text-slate-400 text-sm">对比数据 (Correlation Data)</span>
              <button
                onClick={() => copyToClipboard(will.correlationData!, 'correlation')}
                className="text-slate-500 hover:text-blue-400 transition-colors"
              >
                {copiedField === 'correlation' ? <CheckCircle2 className="w-4 h-4 text-emerald-400" /> : <Copy className="w-4 h-4" />}
              </button>
            </div>
            <pre className="text-slate-300 text-sm font-mono whitespace-pre-wrap break-all">
              {will.correlationData}
            </pre>
          </div>
        )}
      </InfoCard>

      {will.userProperties && will.userProperties.length > 0 && (
        <InfoCard title="用户属性" className="lg:col-span-2">
          <div className="grid grid-cols-2 gap-4">
            {will.userProperties.map((prop, index) => (
              <div key={`${prop.key}-${index}`} className="flex items-center justify-between py-2 border-b border-slate-700/50">
                <span className="text-slate-400 text-sm">{prop.key}</span>
                <span className="text-white text-sm font-mono">{prop.value}</span>
              </div>
            ))}
          </div>
        </InfoCard>
      )}
    </div>
  );
}
