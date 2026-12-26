import { useCallback, useEffect, useRef, useState } from 'react';
import { motion } from 'framer-motion';
import { Link } from 'react-router-dom';
import {
  Users,
  Wifi,
  MessageSquare,
  Database,
  HardDrive,
  Activity,
  TrendingUp,
  Server,
  RefreshCw,
  ArrowUpRight
} from 'lucide-react';
import {
  getMetricsOverview,
  getClusterSummary,
  getUsers,
  getRetainedMessages,
  getOfflineMessages,
  type MetricsOverviewVO,
  type ClusterSummaryVO
} from '../api';

const AUTO_REFRESH_MS = 10_000;

const StatCard = ({ icon: Icon, label, value, subtext, color, to, title }: {
  icon: typeof Users;
  label: string;
  value: string | number;
  subtext?: string;
  color: string;
  to?: string;
  title?: string;
}) => {
  const card = (
    <motion.div
      initial={{ opacity: 0, y: 20 }}
      animate={{ opacity: 1, y: 0 }}
      className={`bg-slate-800/50 border border-slate-700/50 rounded-xl p-6 transition-all ${
        to
          ? 'group hover:bg-slate-800/70 hover:border-blue-500/40 hover:-translate-y-0.5 cursor-pointer'
          : 'hover:bg-slate-800/70'
      }`}
    >
      <div className="flex items-start justify-between">
        <div className={`p-3 rounded-lg ${color}`}>
          <Icon className="w-6 h-6 text-white" />
        </div>
        {to && (
          <ArrowUpRight className="w-4 h-4 text-slate-500 group-hover:text-blue-300 transition-colors" />
        )}
      </div>
      <div className="mt-4">
        <p className="text-slate-400 text-sm">{label}</p>
        <p className="text-2xl font-bold text-white mt-1">{value}</p>
        {subtext && <p className="text-slate-500 text-xs mt-1">{subtext}</p>}
      </div>
    </motion.div>
  );
  return to ? (
    <Link
      to={to}
      title={title}
      className="block rounded-xl focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500"
    >
      {card}
    </Link>
  ) : card;
};

const SimpleBarChart = ({ data, color }: { data: number[]; color: string }) => {
  const max = Math.max(0, ...data);
  return (
    <div className="flex items-end gap-0.5 h-24">
      {data.length === 0 ? (
        <div className="w-full h-full flex items-center justify-center text-xs text-slate-500">等待采集数据...</div>
      ) : data.map((v, i) => (
        <motion.div
          key={i}
          initial={{ height: 0 }}
          animate={{ height: max > 0 ? `${(v / max) * 100}%` : '2%' }}
          transition={{ duration: 0.2 }}
          title={`${v.toLocaleString('zh-CN')}`}
          className={`flex-1 rounded-t ${color} opacity-80 hover:opacity-100`}
        />
      ))}
    </div>
  );
};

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

export default function Dashboard() {
  const [scope, setScope] = useState<'cluster' | 'local'>('cluster');
  const [overview, setOverview] = useState<MetricsOverviewVO | null>(null);
  const [summary, setSummary] = useState<ClusterSummaryVO | null>(null);
  const [totalUsers, setTotalUsers] = useState(0);
  const [totalRetained, setTotalRetained] = useState(0);
  const [totalOffline, setTotalOffline] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const inFlight = useRef(false);

  const load = useCallback(async () => {
    if (inFlight.current) return;
    inFlight.current = true;
    try {
      const [ov, cl, users, retained, offline] = await Promise.allSettled([
        getMetricsOverview(scope),
        getClusterSummary(),
        getUsers({ page: 1, pageSize: 1 }),
        getRetainedMessages({ page: 1, pageSize: 1 }),
        getOfflineMessages({ page: 1, pageSize: 1 })
      ]);
      if (ov.status === 'fulfilled') setOverview(ov.value);
      if (cl.status === 'fulfilled') setSummary(cl.value);
      if (users.status === 'fulfilled') setTotalUsers(users.value.total);
      if (retained.status === 'fulfilled') setTotalRetained(retained.value.total);
      if (offline.status === 'fulfilled') setTotalOffline(offline.value.total);
      if (ov.status === 'rejected') setError(ov.reason?.message || '加载消息统计失败');
      else setError('');
    } finally {
      setLoading(false);
      inFlight.current = false;
    }
  }, [scope]);

  useEffect(() => {
    load();
    const timer = window.setInterval(load, AUTO_REFRESH_MS);
    return () => window.clearInterval(timer);
  }, [load]);

  const trends = overview?.trends ?? [];
  const inbound = overview?.total.inbound;
  const outbound = overview?.total.outbound;

  if (loading && !overview) {
    return (
      <div className="flex items-center justify-center h-96">
        <div className="animate-spin rounded-full h-8 w-8 border-b-2 border-blue-500" />
      </div>
    );
  }

  return (
    <div className="p-6 space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold text-white">系统概览</h1>
          <p className="text-slate-400 text-sm mt-1">MQTT Broker 实时监控面板 · 每 10 秒自动刷新</p>
        </div>
        <div className="flex items-center gap-2">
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
          <button
            onClick={load}
            title="立即刷新"
            className="p-2 text-slate-400 hover:text-white bg-slate-800 border border-slate-700 rounded-lg"
          >
            <RefreshCw className="w-4 h-4" />
          </button>
          <Link
            to="/monitor/metrics"
            className="flex items-center gap-1.5 px-3 py-1.5 text-sm text-blue-300 bg-blue-500/10 hover:bg-blue-500/20 border border-blue-500/30 rounded-lg transition-colors"
          >
            详细统计
            <ArrowUpRight className="w-4 h-4" />
          </Link>
        </div>
      </div>

      {error && (
        <div className="bg-red-500/10 border border-red-500/30 text-red-300 px-4 py-3 rounded-lg text-sm">{error}</div>
      )}

      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
        <StatCard
          icon={Users}
          label="总用户数"
          value={formatNumber(totalUsers)}
          subtext="包含超级用户"
          color="bg-blue-500"
          to="/settings/users"
          title="前往用户管理"
        />
        <StatCard
          icon={Wifi}
          label="在线客户端"
          value={formatNumber(summary?.onlineConnections)}
          subtext={`集群节点: ${summary?.nodeCount ?? '-'}`}
          color="bg-green-500"
          to="/monitor/clients"
          title="前往客户端管理"
        />
        <StatCard
          icon={MessageSquare}
          label="订阅总数"
          value={formatNumber(summary?.totalSubscriptions)}
          subtext="活跃订阅关系"
          color="bg-purple-500"
          to="/monitor/topics"
          title="前往订阅管理"
        />
        <StatCard
          icon={Database}
          label="保留消息"
          value={formatNumber(totalRetained)}
          subtext="持久化消息"
          color="bg-orange-500"
          to="/monitor/retained"
          title="前往保留消息"
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <motion.div
          initial={{ opacity: 0, y: 20 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ delay: 0.2 }}
          className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6"
        >
          <div className="flex items-center justify-between mb-4">
            <div className="flex items-center gap-2">
              <Activity className="w-5 h-5 text-blue-400" />
              <h3 className="text-white font-semibold">消息速率（上行 / 下行）</h3>
            </div>
            <span className="text-sm font-semibold text-blue-400">
              {formatNumber(inbound?.messagesPerSec)}+{formatNumber(outbound?.messagesPerSec)}
              <span className="text-xs text-slate-400 ml-1">msg/s</span>
            </span>
          </div>
          <SimpleBarChart data={trends.map(t => t.inboundMessagesPerSec)} color="bg-blue-500" />
          <SimpleBarChart data={trends.map(t => t.outboundMessagesPerSec)} color="bg-emerald-500" />
          <div className="flex justify-between text-xs text-slate-500 mt-2">
            <span>-60s</span>
            <span>-30s</span>
            <span>现在</span>
          </div>
        </motion.div>

        <motion.div
          initial={{ opacity: 0, y: 20 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ delay: 0.3 }}
          className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6"
        >
          <div className="flex items-center justify-between mb-4">
            <div className="flex items-center gap-2">
              <TrendingUp className="w-5 h-5 text-green-400" />
              <h3 className="text-white font-semibold">流量速率（上行 / 下行）</h3>
            </div>
            <span className="text-sm font-semibold text-green-400">
              {formatBytes(inbound?.bytesPerSec)} / {formatBytes(outbound?.bytesPerSec)}/s
            </span>
          </div>
          <SimpleBarChart data={trends.map(t => t.inboundBytesPerSec)} color="bg-violet-500" />
          <SimpleBarChart data={trends.map(t => t.outboundBytesPerSec)} color="bg-amber-500" />
          <div className="flex justify-between text-xs text-slate-500 mt-2">
            <span>-60s</span>
            <span>-30s</span>
            <span>现在</span>
          </div>
        </motion.div>
      </div>

      <motion.div
        initial={{ opacity: 0, y: 20 }}
        animate={{ opacity: 1, y: 0 }}
        transition={{ delay: 0.4 }}
        className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6"
      >
        <div className="flex items-center gap-2 mb-4">
          <HardDrive className="w-5 h-5 text-slate-400" />
          <h3 className="text-white font-semibold">累计消息与流量（COLD 区持久化）</h3>
        </div>
        <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
          <div className="bg-slate-900/50 rounded-lg p-4">
            <p className="text-slate-400 text-xs">上行累计消息</p>
            <p className="text-white font-medium mt-1">{formatNumber(inbound?.totalMessages)}</p>
            <p className="text-slate-500 text-xs mt-1">
              QoS 0/1/2：{formatNumber(inbound?.qos0Messages)} / {formatNumber(inbound?.qos1Messages)} / {formatNumber(inbound?.qos2Messages)}
            </p>
          </div>
          <div className="bg-slate-900/50 rounded-lg p-4">
            <p className="text-slate-400 text-xs">下行累计消息</p>
            <p className="text-white font-medium mt-1">{formatNumber(outbound?.totalMessages)}</p>
            <p className="text-slate-500 text-xs mt-1">
              QoS 0/1/2：{formatNumber(outbound?.qos0Messages)} / {formatNumber(outbound?.qos1Messages)} / {formatNumber(outbound?.qos2Messages)}
            </p>
          </div>
          <div className="bg-slate-900/50 rounded-lg p-4">
            <p className="text-slate-400 text-xs">上行累计流量</p>
            <p className="text-white font-medium mt-1">{formatBytes(inbound?.totalBytes)}</p>
            <p className="text-slate-500 text-xs mt-1">离线消息 {formatNumber(totalOffline)} 条</p>
          </div>
          <div className="bg-slate-900/50 rounded-lg p-4">
            <p className="text-slate-400 text-xs">下行累计流量</p>
            <p className="text-white font-medium mt-1">{formatBytes(outbound?.totalBytes)}</p>
            <p className="text-slate-500 text-xs mt-1">在线节点 {overview?.onlineNodes ?? summary?.nodeCount ?? '-'} 个</p>
          </div>
        </div>
        <div className="flex items-center gap-2 mt-4 text-xs text-slate-500">
          <Server className="w-3.5 h-3.5" />
          <span>统计数据来自真实消息收发链路，不含控制报文与传输层帧头；累计跨重启保留，速率重启后从零重新采集。</span>
        </div>
      </motion.div>
    </div>
  );
}
