import React, { useState, useEffect, useCallback, useRef } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import {
  Server,
  Cpu,
  HardDrive,
  Activity,
  Wifi,
  Clock,
  X,
  Filter,
  Search,
  Shield,
  Zap,
  RefreshCw,
  Database,
  AlertCircle,
  CheckCircle2,
  Layers,
  Radio,
  ChevronRight
} from 'lucide-react';
import {
  getClusterSummary,
  getClusterNodes,
  getClusterNodeDetail,
  getClusterCaches,
  type ClusterSummaryVO,
  type ClusterNodeVO,
  type ClusterNodeDetailVO,
  type ClusterCacheVO
} from '../api';

const AUTO_REFRESH_MS = 10_000;
const AUTO_REFRESH_STORAGE_KEY = 'jmqtt.cluster.autoRefresh';

const roleConfig: Record<string, { icon: typeof Shield; color: string; bg: string; label: string }> = {
  keeper: { icon: Shield, color: 'text-violet-400', bg: 'bg-violet-500/20', label: 'Keeper' },
  worker: { icon: Zap, color: 'text-cyan-400', bg: 'bg-cyan-500/20', label: 'Worker' }
};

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

function formatDuration(ms: number | null | undefined): string {
  if (ms == null || ms < 0) return '-';
  const totalSec = Math.floor(ms / 1000);
  const days = Math.floor(totalSec / 86400);
  const hours = Math.floor((totalSec % 86400) / 3600);
  const mins = Math.floor((totalSec % 3600) / 60);
  const secs = totalSec % 60;
  if (days > 0) return `${days}天 ${hours}小时`;
  if (hours > 0) return `${hours}小时 ${mins}分`;
  if (mins > 0) return `${mins}分 ${secs}秒`;
  return `${secs}秒`;
}

function formatTime(ts: number | null | undefined): string {
  if (!ts) return '-';
  return new Date(ts).toLocaleString('zh-CN');
}

function percentColor(pct: number): string {
  return pct > 80 ? 'bg-red-500' : pct > 60 ? 'bg-amber-500' : 'bg-emerald-500';
}

function percentText(pct: number): string {
  return pct > 80 ? 'text-red-400' : pct > 60 ? 'text-amber-400' : 'text-emerald-400';
}

function roleOf(role: string) {
  return roleConfig[role] ?? { icon: Server, color: 'text-slate-400', bg: 'bg-slate-600/30', label: role || 'unknown' };
}

export default function ClusterNodes() {
  const [summary, setSummary] = useState<ClusterSummaryVO | null>(null);
  const [nodes, setNodes] = useState<ClusterNodeVO[]>([]);
  const [caches, setCaches] = useState<ClusterCacheVO[]>([]);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [loadError, setLoadError] = useState('');
  const [lastUpdated, setLastUpdated] = useState<number | null>(null);

  const [autoRefresh, setAutoRefresh] = useState<boolean>(() => {
    try {
      return localStorage.getItem(AUTO_REFRESH_STORAGE_KEY) === '1';
    } catch {
      return false;
    }
  });

  const [searchTerm, setSearchTerm] = useState('');
  const [filterRole, setFilterRole] = useState('all');
  const [filterScope, setFilterScope] = useState('all');
  const [cacheSearch, setCacheSearch] = useState('');

  const [detailBrokerId, setDetailBrokerId] = useState<string | null>(null);
  const [detail, setDetail] = useState<ClusterNodeDetailVO | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState('');

  const inFlight = useRef(false);

  const loadAll = useCallback(async (manual = false) => {
    if (inFlight.current) return;
    inFlight.current = true;
    if (manual) setRefreshing(true);
    try {
      const [s, n, c] = await Promise.all([
        getClusterSummary(),
        getClusterNodes(),
        getClusterCaches()
      ]);
      setSummary(s);
      setNodes(n);
      setCaches(c);
      setLastUpdated(Date.now());
      setLoadError('');
    } catch (e) {
      setLoadError(e instanceof Error ? e.message : '加载集群信息失败');
    } finally {
      setLoading(false);
      setRefreshing(false);
      inFlight.current = false;
    }
  }, []);

  useEffect(() => {
    void loadAll();
  }, [loadAll]);

  useEffect(() => {
    if (!autoRefresh) return;
    const timer = window.setInterval(() => { void loadAll(); }, AUTO_REFRESH_MS);
    return () => window.clearInterval(timer);
  }, [autoRefresh, loadAll]);

  const toggleAutoRefresh = () => {
    setAutoRefresh(prev => {
      const next = !prev;
      try {
        localStorage.setItem(AUTO_REFRESH_STORAGE_KEY, next ? '1' : '0');
      } catch { /* ignore */ }
      return next;
    });
  };

  useEffect(() => {
    if (!detailBrokerId) {
      setDetail(null);
      return;
    }
    let cancelled = false;
    setDetailLoading(true);
    setDetailError('');
    getClusterNodeDetail(detailBrokerId)
      .then(data => { if (!cancelled) setDetail(data); })
      .catch(e => { if (!cancelled) setDetailError(e instanceof Error ? e.message : '加载节点详情失败'); })
      .finally(() => { if (!cancelled) setDetailLoading(false); });
    return () => { cancelled = true; };
  }, [detailBrokerId]);

  const filteredNodes = nodes.filter(node => {
    const kw = searchTerm.trim().toLowerCase();
    const matchesSearch = !kw ||
      node.brokerId.toLowerCase().includes(kw) ||
      node.addresses.some(a => a.toLowerCase().includes(kw)) ||
      node.hostNames.some(h => h.toLowerCase().includes(kw));
    const matchesRole = filterRole === 'all' || node.role === filterRole;
    const matchesScope = filterScope === 'all'
      || (filterScope === 'local' && node.local)
      || (filterScope === 'baseline' && node.inBaseline);
    return matchesSearch && matchesRole && matchesScope;
  });

  const filteredCaches = caches.filter(c =>
    !cacheSearch.trim() || c.name.toLowerCase().includes(cacheSearch.trim().toLowerCase())
  );

  const clusterState = summary?.clusterState ?? 'UNKNOWN';
  const activeCluster = clusterState === 'ACTIVE';
  const totalConnections = summary?.onlineConnections ?? nodes.reduce((s, n) => s + n.onlineConnections, 0);
  const totalSubscriptions = summary?.totalSubscriptions ?? nodes.reduce((s, n) => s + n.subscriptionCount, 0);

  return (
    <div className="p-6 space-y-6">
      <div className="flex items-start justify-between gap-4 flex-wrap">
        <div>
          <h1 className="text-2xl font-bold text-white flex items-center gap-3">
            <Server className="w-7 h-7 text-violet-400" />
            集群管理
          </h1>
          <p className="text-slate-400 mt-1">Ignite 集群拓扑、节点资源与缓存监控（只读）</p>
        </div>
        <div className="flex items-center gap-3 flex-wrap">
          <button
            type="button"
            onClick={toggleAutoRefresh}
            title="开启后每 10 秒自动刷新一次"
            className={`flex items-center gap-2 px-3 py-2 rounded-lg text-sm border transition-colors ${
              autoRefresh
                ? 'bg-emerald-500/15 border-emerald-500/40 text-emerald-300'
                : 'bg-slate-800 border-slate-700 text-slate-400 hover:text-slate-200'
            }`}
          >
            <Radio className={`w-4 h-4 ${autoRefresh ? 'animate-pulse' : ''}`} />
            自动刷新 10s
            <span className={`relative inline-flex h-4 w-8 items-center rounded-full transition-colors ${
              autoRefresh ? 'bg-emerald-500' : 'bg-slate-600'
            }`}>
              <span className={`inline-block h-3 w-3 transform rounded-full bg-white transition-transform ${
                autoRefresh ? 'translate-x-4' : 'translate-x-0.5'
              }`} />
            </span>
          </button>
          <button
            type="button"
            onClick={() => void loadAll(true)}
            disabled={refreshing}
            className="flex items-center gap-2 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
          >
            <RefreshCw className={`w-4 h-4 ${refreshing ? 'animate-spin' : ''}`} />
            刷新
          </button>
        </div>
      </div>

      {loadError && (
        <div className="p-3 rounded-lg bg-red-500/15 border border-red-500/30 text-red-300 text-sm flex items-center gap-2">
          <AlertCircle className="w-4 h-4 shrink-0" />
          <span>{loadError}</span>
          <button onClick={() => void loadAll(true)} className="ml-auto underline text-xs">重试</button>
        </div>
      )}

      {summary?.localBrokerId && (
        <div className="text-xs text-slate-500 flex items-center gap-2">
          <CheckCircle2 className="w-3.5 h-3.5 text-emerald-500" />
          当前节点：<span className="font-mono text-slate-400">{summary.localBrokerId}</span>
          {lastUpdated && <span>· 最近更新 {new Date(lastUpdated).toLocaleTimeString('zh-CN')}</span>}
        </div>
      )}

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <motion.div initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }} className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-4">
          <div className="flex items-center gap-3 mb-2">
            <div className="p-2 bg-violet-500/20 rounded-lg"><Activity className="w-5 h-5 text-violet-400" /></div>
            <span className="text-slate-400 text-sm">集群状态</span>
          </div>
          <p className={`text-2xl font-bold ${activeCluster ? 'text-emerald-400' : 'text-amber-400'}`}>{clusterState}</p>
          <p className="text-xs text-slate-500 mt-1">Baseline 节点 {summary?.baselineNodeCount ?? 0} 个</p>
        </motion.div>

        <motion.div initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: 0.05 }} className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-4">
          <div className="flex items-center gap-3 mb-2">
            <div className="p-2 bg-cyan-500/20 rounded-lg"><Wifi className="w-5 h-5 text-cyan-400" /></div>
            <span className="text-slate-400 text-sm">在线节点</span>
          </div>
          <p className="text-2xl font-bold text-white">{summary?.nodeCount ?? nodes.length}</p>
          <p className="text-xs text-slate-500 mt-1">
            Keeper {summary?.keeperCount ?? 0} · Worker {summary?.workerCount ?? 0}
          </p>
        </motion.div>

        <motion.div initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: 0.1 }} className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-4">
          <div className="flex items-center gap-3 mb-2">
            <div className="p-2 bg-emerald-500/20 rounded-lg"><Radio className="w-5 h-5 text-emerald-400" /></div>
            <span className="text-slate-400 text-sm">在线连接总数</span>
          </div>
          <p className="text-2xl font-bold text-white">{totalConnections.toLocaleString()}</p>
          <p className="text-xs text-slate-500 mt-1">sessionCache 中 ONLINE 会话</p>
        </motion.div>

        <motion.div initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: 0.15 }} className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-4">
          <div className="flex items-center gap-3 mb-2">
            <div className="p-2 bg-blue-500/20 rounded-lg"><Layers className="w-5 h-5 text-blue-400" /></div>
            <span className="text-slate-400 text-sm">订阅总数 / 缓存数</span>
          </div>
          <p className="text-2xl font-bold text-white">{totalSubscriptions.toLocaleString()} <span className="text-sm text-slate-500">/ {summary?.cacheCount ?? caches.length}</span></p>
          <p className="text-xs text-slate-500 mt-1">subscriptionCache 全集群汇总</p>
        </motion.div>
      </div>

      <div className="mb-4 flex gap-3 flex-wrap">
        <div className="flex-1 min-w-[220px] relative">
          <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400" />
          <input
            type="text"
            placeholder="搜索节点 ID、地址或主机名..."
            value={searchTerm}
            onChange={e => setSearchTerm(e.target.value)}
            className="w-full pl-9 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white text-sm placeholder-slate-500 focus:outline-none focus:border-violet-500"
          />
        </div>
        <div className="relative">
          <Filter className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400" />
          <select
            value={filterRole}
            onChange={e => setFilterRole(e.target.value)}
            className="pl-9 pr-8 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white text-sm focus:outline-none focus:border-violet-500 appearance-none cursor-pointer"
          >
            <option value="all">所有角色</option>
            <option value="keeper">Keeper</option>
            <option value="worker">Worker</option>
          </select>
        </div>
        <div className="relative">
          <Filter className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400" />
          <select
            value={filterScope}
            onChange={e => setFilterScope(e.target.value)}
            className="pl-9 pr-8 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white text-sm focus:outline-none focus:border-violet-500 appearance-none cursor-pointer"
          >
            <option value="all">全部节点</option>
            <option value="local">仅本节点</option>
            <option value="baseline">Baseline 内</option>
          </select>
        </div>
      </div>

      {loading ? (
        <div className="flex items-center justify-center h-48">
          <div className="animate-spin rounded-full h-8 w-8 border-b-2 border-violet-500" />
        </div>
      ) : (
        <div className="bg-slate-800 rounded-xl border border-slate-700 overflow-hidden">
          <div className="px-4 py-3 border-b border-slate-700 flex items-center justify-between">
            <h2 className="text-base font-semibold text-white flex items-center gap-2">
              <Server className="w-4 h-4 text-violet-400" />
              节点列表
              <span className="text-xs font-normal text-slate-400">({filteredNodes.length})</span>
            </h2>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full">
              <thead className="bg-slate-900/50">
                <tr>
                  <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">节点 ID</th>
                  <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">角色</th>
                  <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">状态</th>
                  <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">地址</th>
                  <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">CPU 负载 / 堆内存</th>
                  <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">连接 / 订阅</th>
                  <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">运行时长</th>
                  <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">操作</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-700">
                {filteredNodes.map(node => {
                  const role = roleOf(node.role);
                  const RoleIcon = role.icon;
                  const cpuPct = Math.max(0, Math.min(100, node.cpuLoad * 100));
                  return (
                    <motion.tr key={node.brokerId} initial={{ opacity: 0 }} animate={{ opacity: 1 }} className="hover:bg-slate-700/40 cursor-pointer" onClick={() => setDetailBrokerId(node.brokerId)}>
                      <td className="px-4 py-3">
                        <div className="flex items-center gap-2 flex-wrap">
                          <RoleIcon className={`w-4 h-4 shrink-0 ${role.color}`} />
                          <span className="text-white font-medium font-mono text-xs">{node.brokerId}</span>
                          {node.local && (
                            <span className="px-1.5 py-0.5 rounded bg-blue-500/20 text-blue-300 text-[10px]">本节点</span>
                          )}
                        </div>
                      </td>
                      <td className="px-4 py-3">
                        <span className={`px-2 py-1 rounded text-xs ${role.bg} ${role.color}`}>{role.label}</span>
                      </td>
                      <td className="px-4 py-3">
                        <div className="flex items-center gap-2">
                          <span className="w-2 h-2 rounded-full bg-emerald-500" />
                          <span className="text-xs text-emerald-400">在线</span>
                          <span className={`text-[10px] px-1.5 py-0.5 rounded ${node.inBaseline ? 'bg-emerald-500/10 text-emerald-300/80' : 'bg-amber-500/10 text-amber-300/80'}`}>
                            {node.inBaseline ? 'Baseline 内' : 'Baseline 外'}
                          </span>
                        </div>
                      </td>
                      <td className="px-4 py-3 text-slate-300 font-mono text-xs">
                        {node.addresses.join(', ') || '-'}
                      </td>
                      <td className="px-4 py-3">
                        <div className="space-y-1 min-w-[130px]">
                          <div className="flex items-center gap-2">
                            <Cpu className="w-3 h-3 text-slate-400" />
                            <div className="w-14 h-1.5 bg-slate-700 rounded-full overflow-hidden">
                              <div className={`h-full rounded-full ${percentColor(cpuPct)}`} style={{ width: `${cpuPct}%` }} />
                            </div>
                            <span className="text-xs text-slate-400">{cpuPct.toFixed(1)}%</span>
                          </div>
                          <div className="flex items-center gap-2">
                            <HardDrive className="w-3 h-3 text-slate-400" />
                            <div className="w-14 h-1.5 bg-slate-700 rounded-full overflow-hidden">
                              <div className={`h-full rounded-full ${percentColor(node.heapUsagePercent)}`} style={{ width: `${node.heapUsagePercent}%` }} />
                            </div>
                            <span className="text-xs text-slate-400">{node.heapUsagePercent.toFixed(1)}%</span>
                          </div>
                        </div>
                      </td>
                      <td className="px-4 py-3 text-sm text-slate-300">
                        {node.onlineConnections.toLocaleString()} / {node.subscriptionCount.toLocaleString()}
                      </td>
                      <td className="px-4 py-3 text-sm text-slate-400">{formatDuration(node.upTimeMs)}</td>
                      <td className="px-4 py-3">
                        <button
                          onClick={e => { e.stopPropagation(); setDetailBrokerId(node.brokerId); }}
                          className="flex items-center gap-1 text-violet-400 hover:text-violet-300 text-sm"
                        >
                          详情 <ChevronRight className="w-3.5 h-3.5" />
                        </button>
                      </td>
                    </motion.tr>
                  );
                })}
              </tbody>
            </table>
          </div>
          {filteredNodes.length === 0 && (
            <div className="text-center py-12 text-slate-500">
              <Server className="w-12 h-12 mx-auto mb-3 opacity-50" />
              <p>暂无匹配的节点</p>
            </div>
          )}
        </div>
      )}

      <div className="bg-slate-800 rounded-xl border border-slate-700 overflow-hidden">
        <div className="px-4 py-3 border-b border-slate-700 flex items-center justify-between gap-3 flex-wrap">
          <div>
            <h2 className="text-base font-semibold text-white flex items-center gap-2">
              <Database className="w-4 h-4 text-blue-400" />
              缓存监控
              <span className="text-xs font-normal text-slate-400">({filteredCaches.length})</span>
            </h2>
            <p className="text-xs text-slate-500 mt-0.5">条目数与命中率为当前查询节点本地指标；PARTITIONED 缓存仅统计本节点持有的分区（含备份）</p>
          </div>
          <div className="relative">
            <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-3.5 h-3.5 text-slate-400" />
            <input
              type="text"
              placeholder="筛选缓存名..."
              value={cacheSearch}
              onChange={e => setCacheSearch(e.target.value)}
              className="pl-8 pr-3 py-1.5 bg-slate-900/60 border border-slate-700 rounded-lg text-white text-xs placeholder-slate-500 focus:outline-none focus:border-blue-500"
            />
          </div>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full">
            <thead className="bg-slate-900/50">
              <tr>
                <th className="px-4 py-3 text-left text-xs font-medium text-slate-400">缓存名称</th>
                <th className="px-4 py-3 text-left text-xs font-medium text-slate-400">模式</th>
                <th className="px-4 py-3 text-left text-xs font-medium text-slate-400">Region</th>
                <th className="px-4 py-3 text-left text-xs font-medium text-slate-400">备份</th>
                <th className="px-4 py-3 text-right text-xs font-medium text-slate-400">本地条目数</th>
                <th className="px-4 py-3 text-right text-xs font-medium text-slate-400">命中率</th>
                <th className="px-4 py-3 text-right text-xs font-medium text-slate-400">Gets / Puts / Removes</th>
                <th className="px-4 py-3 text-right text-xs font-medium text-slate-400">平均读耗时</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-700">
              {filteredCaches.map(c => (
                <tr key={c.name} className="hover:bg-slate-700/40">
                  <td className="px-4 py-2.5 text-sm text-white font-mono">{c.name}</td>
                  <td className="px-4 py-2.5 text-xs text-slate-300">{c.cacheMode ?? '-'}</td>
                  <td className="px-4 py-2.5 text-xs text-slate-400">{c.dataRegionName ?? '-'}</td>
                  <td className="px-4 py-2.5 text-xs text-slate-400">{c.backups}</td>
                  <td className="px-4 py-2.5 text-right text-sm text-slate-200">{c.size.toLocaleString()}</td>
                  <td className="px-4 py-2.5 text-right text-sm">
                    {c.hitPercent == null ? (
                      <span className="text-slate-500" title="缓存开启统计后出现命中率">-</span>
                    ) : (
                      <span className={percentText(c.hitPercent)}>{c.hitPercent.toFixed(1)}%</span>
                    )}
                  </td>
                  <td className="px-4 py-2.5 text-right text-xs text-slate-400 font-mono">
                    {c.cacheGets.toLocaleString()} / {c.cachePuts.toLocaleString()} / {c.cacheRemovals.toLocaleString()}
                  </td>
                  <td className="px-4 py-2.5 text-right text-xs text-slate-400">{c.averageGetTime.toFixed(2)} ms</td>
                </tr>
              ))}
            </tbody>
          </table>
          {filteredCaches.length === 0 && (
            <div className="text-center py-10 text-slate-500 text-sm">暂无缓存数据</div>
          )}
        </div>
      </div>

      <AnimatePresence>
        {detailBrokerId && (
          <motion.div
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex justify-end z-50"
            onClick={() => setDetailBrokerId(null)}
          >
            <motion.div
              initial={{ x: '100%' }}
              animate={{ x: 0 }}
              exit={{ x: '100%' }}
              transition={{ type: 'spring', damping: 28, stiffness: 260 }}
              className="bg-slate-800 border-l border-slate-700 w-full max-w-xl h-full overflow-y-auto"
              onClick={e => e.stopPropagation()}
            >
              <div className="px-6 py-5 border-b border-slate-700 flex items-center justify-between sticky top-0 bg-slate-800 z-10">
                <div className="min-w-0">
                  <h2 className="text-lg font-bold text-white truncate">节点详情</h2>
                  <p className="text-xs text-slate-400 font-mono truncate mt-0.5">{detailBrokerId}</p>
                </div>
                <button
                  onClick={() => setDetailBrokerId(null)}
                  className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg transition-colors"
                >
                  <X className="w-5 h-5" />
                </button>
              </div>

              {detailLoading ? (
                <div className="flex items-center justify-center h-40">
                  <div className="animate-spin rounded-full h-7 w-7 border-b-2 border-violet-500" />
                </div>
              ) : detailError ? (
                <div className="p-6 text-red-300 text-sm flex items-center gap-2">
                  <AlertCircle className="w-4 h-4" /> {detailError}
                </div>
              ) : detail ? (
                <div className="p-6 space-y-6">
                  <div className="grid grid-cols-2 gap-3">
                    <InfoCard label="角色" value={roleOf(detail.role).label} />
                    <InfoCard label="状态" value={`在线 · ${detail.inBaseline ? 'Baseline 内' : 'Baseline 外'}`} />
                    <InfoCard label="Ignite 版本" value={detail.version ?? '-'} />
                    <InfoCard label="本节点" value={detail.local ? '是' : '否'} />
                    <InfoCard label="启动时间" value={formatTime(detail.startTime)} />
                    <InfoCard label="运行时长" value={formatDuration(detail.upTimeMs)} />
                  </div>

                  <div className="bg-slate-900/50 rounded-lg p-4 space-y-4">
                    <h3 className="text-sm font-semibold text-white flex items-center gap-2">
                      <Cpu className="w-4 h-4 text-violet-400" /> 资源指标
                    </h3>
                    <MetricBar label="CPU 负载" value={`${(detail.cpuLoad * 100).toFixed(1)}%`} pct={Math.min(100, detail.cpuLoad * 100)} />
                    <MetricBar
                      label="JVM 堆内存"
                      value={`${formatBytes(detail.heapUsed)} / ${formatBytes(detail.heapMax)} (${detail.heapUsagePercent.toFixed(1)}%)`}
                      pct={detail.heapUsagePercent}
                    />
                    <div className="grid grid-cols-3 gap-3 pt-1">
                      <MiniStat label="CPU 核数" value={String(detail.totalCpus)} />
                      <MiniStat label="线程数" value={String(detail.threadCount)} />
                      <MiniStat label="活跃任务" value={String(detail.activeJobs)} />
                    </div>
                  </div>

                  <div className="bg-slate-900/50 rounded-lg p-4 space-y-3">
                    <h3 className="text-sm font-semibold text-white flex items-center gap-2">
                      <Activity className="w-4 h-4 text-cyan-400" /> 业务指标
                    </h3>
                    <div className="grid grid-cols-2 gap-3">
                      <MiniStat label="在线连接数" value={detail.onlineConnections.toLocaleString()} />
                      <MiniStat label="订阅数" value={detail.subscriptionCount.toLocaleString()} />
                    </div>
                  </div>

                  <div className="bg-slate-900/50 rounded-lg p-4 space-y-2">
                    <h3 className="text-sm font-semibold text-white flex items-center gap-2">
                      <Wifi className="w-4 h-4 text-emerald-400" /> 网络地址
                    </h3>
                    <div className="text-xs text-slate-400">Addresses</div>
                    <div className="flex flex-wrap gap-1.5">
                      {detail.addresses.map(a => <span key={a} className="px-2 py-1 rounded bg-slate-800 text-slate-300 font-mono text-xs">{a}</span>)}
                    </div>
                    {detail.hostNames.length > 0 && (
                      <>
                        <div className="text-xs text-slate-400 pt-1">HostNames</div>
                        <div className="flex flex-wrap gap-1.5">
                          {detail.hostNames.map(h => <span key={h} className="px-2 py-1 rounded bg-slate-800 text-slate-300 font-mono text-xs">{h}</span>)}
                        </div>
                      </>
                    )}
                    <div className="text-xs text-slate-400 pt-1">Node UUID</div>
                    <div className="text-xs text-slate-300 font-mono break-all">{detail.nodeUuid ?? '-'}</div>
                  </div>

                  {detail.localConfig && (
                    <div className="bg-slate-900/50 rounded-lg p-4 space-y-2">
                      <h3 className="text-sm font-semibold text-white flex items-center gap-2">
                        <Clock className="w-4 h-4 text-blue-400" /> 本机集群启动配置（只读）
                      </h3>
                      <div className="space-y-1.5">
                        {Object.entries(detail.localConfig).map(([k, v]) => (
                          <div key={k} className="flex items-start justify-between gap-4 text-xs border-b border-slate-700/50 pb-1">
                            <span className="text-slate-400 font-mono shrink-0">{k}</span>
                            <span className="text-slate-200 font-mono break-all text-right">
                              {Array.isArray(v) ? v.join(', ') : (v == null ? '-' : String(v))}
                            </span>
                          </div>
                        ))}
                      </div>
                    </div>
                  )}
                </div>
              ) : null}
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>
    </div>
  );
}

const InfoCard: React.FC<{ label: string; value: string }> = ({ label, value }) => (
  <div className="bg-slate-900/50 rounded-lg p-3">
    <p className="text-slate-400 text-xs mb-1">{label}</p>
    <p className="text-white text-sm font-medium break-all">{value}</p>
  </div>
);

const MiniStat: React.FC<{ label: string; value: string }> = ({ label, value }) => (
  <div>
    <p className="text-slate-400 text-xs">{label}</p>
    <p className="text-white text-lg font-bold">{value}</p>
  </div>
);

const MetricBar: React.FC<{ label: string; value: string; pct: number }> = ({ label, value, pct }) => (
  <div>
    <div className="flex items-center justify-between mb-1.5">
      <span className="text-slate-400 text-xs">{label}</span>
      <span className="text-slate-200 text-xs font-medium">{value}</span>
    </div>
    <div className="h-2 bg-slate-700 rounded-full overflow-hidden">
      <div className={`h-full rounded-full ${percentColor(pct)}`} style={{ width: `${Math.max(0, Math.min(100, pct))}%` }} />
    </div>
  </div>
);
