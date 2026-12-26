import React, { useCallback, useEffect, useRef, useState } from 'react';
import { motion } from 'framer-motion';
import {
  Activity,
  ArrowDownToLine,
  ArrowUpFromLine,
  BarChart3,
  Database,
  Layers,
  RefreshCw,
  RotateCcw,
  Server,
  X,
  CheckCircle2,
  AlertCircle
} from 'lucide-react';
import {
  getMetricsOverview,
  getMetricsNodes,
  resetMetrics,
  getMe,
  type MetricsOverviewVO,
  type MetricsNodeVO,
  type MetricsDirectionVO,
  type MetricsTrendPointVO
} from '../api';

const AUTO_REFRESH_MS = 10_000;
const AUTO_REFRESH_STORAGE_KEY = 'jmqtt.metrics.autoRefresh';

function formatNumber(value: number | null | undefined): string {
  if (value == null) return '0';
  return Math.round(value).toLocaleString('zh-CN');
}

function formatBytes(value: number | null | undefined): string {
  if (value == null || value <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let idx = 0;
  let n = value;
  while (n >= 1024 && idx < units.length - 1) {
    n /= 1024;
    idx++;
  }
  return `${n.toFixed(idx === 0 ? 0 : 1)} ${units[idx]}`;
}

function formatRate(value: number | null | undefined): string {
  return `${formatNumber(value)}/s`;
}

const Sparkline: React.FC<{ data: number[]; stroke: string; label: string }> = ({ data, stroke, label }) => {
  const width = 560;
  const height = 96;
  const max = Math.max(1, ...data);
  const points = data.length > 1
    ? data.map((v, i) => `${(i / (data.length - 1)) * width},${height - (v / max) * (height - 12) - 6}`).join(' ')
    : '';
  return (
    <div className="w-full">
      <div className="flex items-center justify-between text-xs text-slate-400 mb-1">
        <span>{label}</span>
        <span>峰值 {formatNumber(max)}/s</span>
      </div>
      <svg viewBox={`0 0 ${width} ${height}`} className="w-full h-24 bg-slate-900/50 rounded-lg border border-slate-700/40">
        {points && <polyline fill="none" stroke={stroke} strokeWidth="2" points={points} />}
      </svg>
    </div>
  );
};

const MetricCard: React.FC<{
  icon: React.ElementType;
  label: string;
  value: string;
  subtext?: string;
  accent: string;
}> = ({ icon: Icon, label, value, subtext, accent }) => (
  <div className="bg-slate-900/50 border border-slate-700/40 rounded-lg p-4">
    <div className="flex items-center gap-2 text-xs text-slate-400">
      <Icon className={`w-4 h-4 ${accent}`} />
      <span>{label}</span>
    </div>
    <p className="text-xl font-semibold text-white mt-2">{value}</p>
    {subtext && <p className="text-xs text-slate-500 mt-1">{subtext}</p>}
  </div>
);

const DirectionDetail: React.FC<{ title: string; dir: MetricsDirectionVO; inbound: boolean }> = ({
  title, dir, inbound
}) => {
  const c = inbound ? dir.inbound : dir.outbound;
  return (
    <div className="bg-slate-900/50 border border-slate-700/40 rounded-lg p-4">
      <p className="text-sm font-medium text-slate-200 mb-3">{title}</p>
      <div className="grid grid-cols-2 md:grid-cols-4 gap-3 text-xs">
        <div>
          <p className="text-slate-500">累计消息</p>
          <p className="text-white font-medium mt-0.5">{formatNumber(c.totalMessages)}</p>
        </div>
        <div>
          <p className="text-slate-500">累计流量</p>
          <p className="text-white font-medium mt-0.5">{formatBytes(c.totalBytes)}</p>
        </div>
        <div>
          <p className="text-slate-500">消息速率</p>
          <p className="text-white font-medium mt-0.5">{formatRate(c.messagesPerSec)}</p>
        </div>
        <div>
          <p className="text-slate-500">流量速率</p>
          <p className="text-white font-medium mt-0.5">{formatBytes(c.bytesPerSec)}/s</p>
        </div>
      </div>
      <div className="grid grid-cols-3 gap-3 text-xs mt-3 pt-3 border-t border-slate-700/40">
        <div>
          <p className="text-slate-500">QoS 0</p>
          <p className="text-slate-200">{formatNumber(c.qos0Messages)} 条 · {formatRate(c.qos0Rate)}</p>
        </div>
        <div>
          <p className="text-slate-500">QoS 1</p>
          <p className="text-slate-200">{formatNumber(c.qos1Messages)} 条 · {formatRate(c.qos1Rate)}</p>
        </div>
        <div>
          <p className="text-slate-500">QoS 2</p>
          <p className="text-slate-200">{formatNumber(c.qos2Messages)} 条 · {formatRate(c.qos2Rate)}</p>
        </div>
      </div>
      {inbound && (c.dupInboundMessages > 0 || c.offlineEnqueued > 0) && (
        <div className="flex gap-5 text-xs text-slate-500 mt-3 pt-3 border-t border-slate-700/40">
          <span>QoS 2 重发：{formatNumber(c.dupInboundMessages)} 条</span>
          <span>离线入队：{formatNumber(c.offlineEnqueued)} 条</span>
        </div>
      )}
      {!inbound && c.resendMessages > 0 && (
        <div className="text-xs text-slate-500 mt-3 pt-3 border-t border-slate-700/40">
          重连补发：{formatNumber(c.resendMessages)} 条 · {formatBytes(c.resendBytes)}
        </div>
      )}
    </div>
  );
};

export default function MessageMetrics() {
  const [scope, setScope] = useState<'cluster' | 'local'>('cluster');
  const [autoRefresh, setAutoRefresh] = useState<boolean>(() => {
    try {
      return localStorage.getItem(AUTO_REFRESH_STORAGE_KEY) === '1';
    } catch {
      return false;
    }
  });
  const [overview, setOverview] = useState<MetricsOverviewVO | null>(null);
  const [nodes, setNodes] = useState<MetricsNodeVO[]>([]);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState('');
  const [lastUpdated, setLastUpdated] = useState<number | null>(null);
  const [isSuperuser, setIsSuperuser] = useState(false);
  const [confirmReset, setConfirmReset] = useState(false);
  const [resetting, setResetting] = useState(false);
  const [notice, setNotice] = useState<{ type: 'success' | 'error'; text: string } | null>(null);
  const inFlight = useRef(false);

  useEffect(() => {
    try {
      localStorage.setItem(AUTO_REFRESH_STORAGE_KEY, autoRefresh ? '1' : '0');
    } catch { /* ignore */ }
  }, [autoRefresh]);

  useEffect(() => {
    getMe().then(me => setIsSuperuser(!!me.superuser)).catch(() => {});
  }, []);

  const load = useCallback(async (manual = false) => {
    if (inFlight.current) return;
    inFlight.current = true;
    if (manual) setRefreshing(true);
    try {
      const [ov, nodeList] = await Promise.all([getMetricsOverview(scope), getMetricsNodes()]);
      setOverview(ov);
      setNodes(nodeList);
      setError('');
      setLastUpdated(Date.now());
    } catch (e: any) {
      setError(e?.message || '加载消息统计失败');
    } finally {
      setLoading(false);
      setRefreshing(false);
      inFlight.current = false;
    }
  }, [scope]);

  useEffect(() => {
    load();
  }, [load]);

  useEffect(() => {
    if (!autoRefresh) return;
    const timer = window.setInterval(() => load(), AUTO_REFRESH_MS);
    return () => window.clearInterval(timer);
  }, [autoRefresh, load]);

  const handleReset = async () => {
    if (resetting) return;
    setResetting(true);
    try {
      await resetMetrics(scope);
      setNotice({ type: 'success', text: `${scope === 'cluster' ? '全集群' : '本节点'}累计已重置，速率与趋势不受影响` });
      setConfirmReset(false);
      await load(true);
    } catch (e: any) {
      setNotice({ type: 'error', text: e?.message || '重置失败' });
    } finally {
      setResetting(false);
    }
  };

  const trends: MetricsTrendPointVO[] = overview?.trends ?? [];

  return (
    <div className="p-6 space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold text-white">消息统计</h1>
          <p className="text-slate-400 text-sm mt-1">
            上行仅在 PUBLISH 入口计一次，下行仅在投递出口计一次；累计持久化于 COLD 区，跨重启保留
          </p>
        </div>
        <div className="flex items-center flex-wrap gap-2">
          <div className="flex bg-slate-800 rounded-lg p-1 border border-slate-700">
            <button
              onClick={() => setScope('cluster')}
              className={`px-3 py-1.5 text-sm rounded-md transition-colors ${scope === 'cluster' ? 'bg-blue-600 text-white' : 'text-slate-400 hover:text-white'}`}
            >
              全集群
            </button>
            <button
              onClick={() => setScope('local')}
              className={`px-3 py-1.5 text-sm rounded-md transition-colors ${scope === 'local' ? 'bg-blue-600 text-white' : 'text-slate-400 hover:text-white'}`}
            >
              本节点
            </button>
          </div>
          <label className="flex items-center gap-2 text-sm text-slate-300 bg-slate-800 border border-slate-700 rounded-lg px-3 py-1.5 cursor-pointer">
            <input
              type="checkbox"
              checked={autoRefresh}
              onChange={e => setAutoRefresh(e.target.checked)}
              className="accent-blue-500"
            />
            10s 自动刷新
          </label>
          <button
            onClick={() => load(true)}
            disabled={refreshing}
            className="flex items-center gap-1.5 px-3 py-1.5 text-sm bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 rounded-lg transition-colors disabled:opacity-50"
          >
            <RefreshCw className={`w-4 h-4 ${refreshing ? 'animate-spin' : ''}`} />
            刷新
          </button>
          {isSuperuser && (
            <button
              onClick={() => setConfirmReset(true)}
              className="flex items-center gap-1.5 px-3 py-1.5 text-sm bg-red-600/20 hover:bg-red-600/30 text-red-300 border border-red-500/40 rounded-lg transition-colors"
            >
              <RotateCcw className="w-4 h-4" />
              重置累计
            </button>
          )}
        </div>
      </div>

      {notice && (
        <div className={`flex items-center justify-between px-4 py-3 rounded-lg border text-sm ${
          notice.type === 'success'
            ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-300'
            : 'bg-red-500/10 border-red-500/30 text-red-300'
        }`}>
          <span className="flex items-center gap-2">
            {notice.type === 'success' ? <CheckCircle2 className="w-4 h-4" /> : <AlertCircle className="w-4 h-4" />}
            {notice.text}
          </span>
          <button onClick={() => setNotice(null)}><X className="w-4 h-4" /></button>
        </div>
      )}
      {error && (
        <div className="bg-red-500/10 border border-red-500/30 text-red-300 px-4 py-3 rounded-lg text-sm">{error}</div>
      )}

      {loading && !overview ? (
        <div className="flex items-center justify-center h-64">
          <div className="animate-spin rounded-full h-8 w-8 border-b-2 border-blue-500" />
        </div>
      ) : overview && (
        <>
          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
            <MetricCard icon={ArrowDownToLine} label="上行消息速率" value={formatRate(overview.total.inbound.messagesPerSec)}
              subtext={`累计 ${formatNumber(overview.total.inbound.totalMessages)} 条`} accent="text-blue-400" />
            <MetricCard icon={ArrowUpFromLine} label="下行消息速率" value={formatRate(overview.total.outbound.messagesPerSec)}
              subtext={`累计 ${formatNumber(overview.total.outbound.totalMessages)} 条`} accent="text-emerald-400" />
            <MetricCard icon={Database} label="上行流量" value={`${formatBytes(overview.total.inbound.totalBytes)}`}
              subtext={`当前 ${formatBytes(overview.total.inbound.bytesPerSec)}/s`} accent="text-violet-400" />
            <MetricCard icon={Database} label="下行流量" value={`${formatBytes(overview.total.outbound.totalBytes)}`}
              subtext={`当前 ${formatBytes(overview.total.outbound.bytesPerSec)}/s`} accent="text-amber-400" />
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
            <DirectionDetail title="上行明细（按原发布 QoS）" dir={overview.total} inbound />
            <DirectionDetail title="下行明细（按实际投递 QoS）" dir={overview.total} inbound={false} />
          </div>

          <motion.div
            initial={{ opacity: 0, y: 12 }}
            animate={{ opacity: 1, y: 0 }}
            className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6 space-y-4"
          >
            <div className="flex items-center justify-between">
              <div className="flex items-center gap-2">
                <BarChart3 className="w-5 h-5 text-blue-400" />
                <h3 className="text-white font-semibold">最近 60 秒速率趋势</h3>
              </div>
              <span className="text-xs text-slate-500">
                {overview.scope === 'cluster' ? `在线节点 ${overview.onlineNodes} 个 · 按槽位求和` : '本节点'} · 1s 粒度
              </span>
            </div>
            <Sparkline data={trends.map(t => t.inboundMessagesPerSec)} stroke="#60a5fa" label="上行消息速率 (msg/s)" />
            <Sparkline data={trends.map(t => t.outboundMessagesPerSec)} stroke="#34d399" label="下行消息速率 (msg/s)" />
            <Sparkline data={trends.map(t => t.inboundBytesPerSec + t.outboundBytesPerSec)} stroke="#fbbf24" label="上下行总流量速率 (B/s)" />
          </motion.div>

          <div className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6">
            <div className="flex items-center gap-2 mb-5">
              <Layers className="w-5 h-5 text-blue-400" />
              <h3 className="text-white font-semibold">节点统计</h3>
              <span className="text-xs text-slate-500 ml-2">各节点累计消息、累计流量与实时速率</span>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-sm text-left">
                <thead className="text-xs text-slate-400 uppercase bg-slate-900/60">
                  <tr>
                    <th className="px-4 py-3">节点</th>
                    <th className="px-4 py-3">状态</th>
                    <th className="px-4 py-3">上行速率 / 累计</th>
                    <th className="px-4 py-3">下行速率 / 累计</th>
                    <th className="px-4 py-3">上行流量 / 速率</th>
                    <th className="px-4 py-3">下行流量 / 速率</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-700/40">
                  {nodes.map(n => (
                    <tr key={n.brokerId} className="hover:bg-slate-700/20">
                      <td className="px-4 py-3 text-white font-medium">
                        <Server className="w-3.5 h-3.5 inline mr-1.5 text-slate-400" />
                        {n.brokerId} {n.local && <span className="ml-1 text-xs text-blue-400">(本节点)</span>}
                      </td>
                      <td className="px-4 py-3">
                        <span className={`px-2 py-0.5 rounded text-xs ${n.online ? 'bg-emerald-500/20 text-emerald-300' : 'bg-slate-600/30 text-slate-400'}`}>
                          {n.online ? '在线' : '已离线'}
                        </span>
                      </td>
                      <td className="px-4 py-3 text-slate-200">{formatRate(n.metrics.inbound.messagesPerSec)} / {formatNumber(n.metrics.inbound.totalMessages)}</td>
                      <td className="px-4 py-3 text-slate-200">{formatRate(n.metrics.outbound.messagesPerSec)} / {formatNumber(n.metrics.outbound.totalMessages)}</td>
                      <td className="px-4 py-3 text-slate-200">{formatBytes(n.metrics.inbound.totalBytes)} / {formatBytes(n.metrics.inbound.bytesPerSec)}/s</td>
                      <td className="px-4 py-3 text-slate-200">{formatBytes(n.metrics.outbound.totalBytes)} / {formatBytes(n.metrics.outbound.bytesPerSec)}/s</td>
                    </tr>
                  ))}
                  {nodes.length === 0 && (
                    <tr><td colSpan={6} className="px-4 py-8 text-center text-slate-500">暂无节点统计数据</td></tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>

          <p className="text-xs text-slate-500 flex items-center gap-1.5">
            <Activity className="w-3.5 h-3.5" />
            统计口径：MQTT PUBLISH 应用层报文字节数，不含 TCP/TLS/WS 帧头与控制报文；下行可能启用 TopicAlias，故上下行字节数不必相等。
            {lastUpdated && ` 最后更新：${new Date(lastUpdated).toLocaleTimeString('zh-CN')}`}
          </p>
        </>
      )}

      {confirmReset && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 px-4">
          <div className="bg-slate-800 border border-slate-700 rounded-xl p-6 max-w-md w-full">
            <div className="flex items-center justify-between mb-3">
              <h3 className="text-lg font-semibold text-white">确认重置统计累计</h3>
              <button onClick={() => setConfirmReset(false)}><X className="w-5 h-5 text-slate-400" /></button>
            </div>
            <p className="text-sm text-slate-400 leading-relaxed">
              将清空{scope === 'cluster' ? '全集群' : '本节点'}的节点、客户端、订阅累计消息与累计流量，并删除 COLD 区持久化数据，操作不可恢复。实时速率与 60s 趋势不受影响。
            </p>
            <div className="flex justify-end gap-3 mt-6">
              <button
                onClick={() => setConfirmReset(false)}
                className="px-4 py-2 text-sm text-slate-300 bg-slate-700 hover:bg-slate-600 rounded-lg"
              >
                取消
              </button>
              <button
                onClick={handleReset}
                disabled={resetting}
                className="px-4 py-2 text-sm text-white bg-red-600 hover:bg-red-700 rounded-lg disabled:opacity-50"
              >
                {resetting ? '重置中...' : '确认重置'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
