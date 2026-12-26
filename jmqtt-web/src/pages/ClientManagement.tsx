import React, { useState, useEffect } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import { useNavigate } from 'react-router-dom';
import {
  Wifi, WifiOff, X, Filter, Search, Eye, AlertCircle,
  ChevronLeft, ChevronRight, RefreshCw, Clock, Power, Shield, Trash2, CheckCircle2
} from 'lucide-react';
import type { ClientSession, ClientStatus } from '../types/mqtt';
import {
  getClients, getMe, disconnectClient, deleteClient, cleanExpiredClients,
  createBlacklistEntry, type BlacklistEntryPayload
} from '../api';

const DEFAULT_PAGE_SIZE = 10;
const PAGE_SIZE_OPTIONS = [10, 20, 50];
const PROTOCOL_OPTIONS = ['3.1', '3.1.1', '5.0'];

type PageItem = number | 'ellipsis-left' | 'ellipsis-right';

function buildPageItems(current: number, total: number): PageItem[] {
  if (total <= 7) return Array.from({ length: total }, (_, i) => i + 1);
  const items: PageItem[] = [1];
  const start = Math.max(2, current - 1);
  const end = Math.min(total - 1, current + 1);
  if (start > 2) items.push('ellipsis-left');
  for (let i = start; i <= end; i++) items.push(i);
  if (end < total - 1) items.push('ellipsis-right');
  items.push(total);
  return items;
}

function formatTime(ts?: number | null): string {
  if (ts == null) return '-';
  return new Date(ts).toLocaleString();
}

/** 把剩余毫秒格式化为倒计时文本：D天 HH:mm:ss 或 HH:mm:ss */
function formatRemaining(ms: number): string {
  const totalSec = Math.max(0, Math.floor(ms / 1000));
  const days = Math.floor(totalSec / 86400);
  const hours = Math.floor((totalSec % 86400) / 3600);
  const minutes = Math.floor((totalSec % 3600) / 60);
  const seconds = totalSec % 60;
  const pad = (n: number) => String(n).padStart(2, '0');
  if (days > 0) return `${days}天 ${pad(hours)}:${pad(minutes)}:${pad(seconds)}`;
  return `${pad(hours)}:${pad(minutes)}:${pad(seconds)}`;
}

/** 过期时间展示：未到期显示倒计时，到期后显示静态时间 */
function renderExpireTime(expireTime: number | null | undefined, now: number) {
  if (expireTime == null) return <span>-</span>;
  if (expireTime > now) {
    return (
      <span className="text-amber-400 font-mono" title={`过期时间：${formatTime(expireTime)}`}>
        {formatRemaining(expireTime - now)}
      </span>
    );
  }
  return <span>{formatTime(expireTime)}</span>;
}

type BlacklistType = 'CLIENT_ID' | 'USERNAME' | 'IP';
type DurationUnit = 'minutes' | 'hours' | 'days';

interface BlacklistFormState {
  type: BlacklistType;
  value: string;
  isPermanent: boolean;
  duration: number;
  durationUnit: DurationUnit;
  reason: string;
}

const DURATION_MULTIPLIERS: Record<DurationUnit, number> = {
  minutes: 60 * 1000,
  hours: 60 * 60 * 1000,
  days: 24 * 60 * 60 * 1000
};

function extractIp(address?: string | null): string {
  if (!address) return '';
  let s = address.trim();
  if (s.startsWith('/')) s = s.slice(1);
  if (s.startsWith('[')) {
    const end = s.indexOf(']');
    return end > 0 ? s.slice(1, end) : s;
  }
  const colon = s.lastIndexOf(':');
  if (colon > 0 && s.indexOf(':') === colon && /^\d+$/.test(s.slice(colon + 1))) {
    return s.slice(0, colon);
  }
  return s;
}

function isValidIpv4(ip: string): boolean {
  const parts = ip.split('.');
  return parts.length === 4 && parts.every(p => /^\d{1,3}$/.test(p) && Number(p) <= 255);
}

/** 前端预校验精确 IP 或 CIDR，最终以服务端校验为准 */
function isValidIpSpec(spec: string): boolean {
  const text = spec.trim();
  const slash = text.indexOf('/');
  const ip = slash < 0 ? text : text.substring(0, slash);
  const prefix = slash < 0 ? null : text.substring(slash + 1);
  const isV4 = isValidIpv4(ip);
  const isV6 = !isV4 && ip.includes(':') && /^[0-9a-fA-F:.]+$/.test(ip);
  if (!isV4 && !isV6) return false;
  if (prefix === null) return true;
  if (!/^\d+$/.test(prefix)) return false;
  const p = Number(prefix);
  return p >= 0 && p <= (isV4 ? 32 : 128);
}

function clientBlacklistValue(client: ClientSession, type: BlacklistType): string {
  if (type === 'CLIENT_ID') return client.clientId || '';
  if (type === 'USERNAME') return client.username || '';
  return extractIp(client.address);
}

const STATUS_META: Record<ClientStatus, { label: string; badge: string; dot: string }> = {
  ONLINE: { label: '在线', badge: 'bg-emerald-500/15 text-emerald-400', dot: 'bg-emerald-400' },
  OFFLINE: { label: '离线', badge: 'bg-amber-500/15 text-amber-400', dot: 'bg-amber-400' },
  EXPIRED: { label: '过期', badge: 'bg-slate-500/15 text-slate-400', dot: 'bg-slate-500' }
};

export default function ClientManagement() {
  const navigate = useNavigate();
  const [clients, setClients] = useState<ClientSession[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(DEFAULT_PAGE_SIZE);
  const [total, setTotal] = useState(0);
  const [totalPages, setTotalPages] = useState(0);
  const [searchTerm, setSearchTerm] = useState('');
  const [appliedKeyword, setAppliedKeyword] = useState('');
  const [protocolVersion, setProtocolVersion] = useState('all');
  const [selectedClient, setSelectedClient] = useState<ClientSession | null>(null);
  const [isSuperuser, setIsSuperuser] = useState<boolean | null>(null);
  const [disconnectTarget, setDisconnectTarget] = useState<ClientSession | null>(null);
  const [disconnecting, setDisconnecting] = useState(false);
  const [disconnectError, setDisconnectError] = useState('');
  const [blacklistTarget, setBlacklistTarget] = useState<ClientSession | null>(null);
  const [blacklistForm, setBlacklistForm] = useState<BlacklistFormState>({
    type: 'CLIENT_ID',
    value: '',
    isPermanent: true,
    duration: 1,
    durationUnit: 'hours',
    reason: ''
  });
  const [blacklisting, setBlacklisting] = useState(false);
  const [blacklistError, setBlacklistError] = useState('');
  const [deleteTarget, setDeleteTarget] = useState<ClientSession | null>(null);
  const [deleting, setDeleting] = useState(false);
  const [deleteError, setDeleteError] = useState('');
  const [cleanExpiredTarget, setCleanExpiredTarget] = useState(false);
  const [cleaningExpired, setCleaningExpired] = useState(false);
  const [cleanExpiredError, setCleanExpiredError] = useState('');
  const [cleanExpiredNotice, setCleanExpiredNotice] = useState('');
  const [now, setNow] = useState<number>(() => Date.now());

  const fetchClients = async (p: number, ps: number, kw: string, version: string) => {
    try {
      setLoading(true);
      setError('');
      let res = await getClients({
        page: p,
        pageSize: ps,
        keyword: kw || undefined,
        protocolVersion: version === 'all' ? undefined : version
      });
      // 当前页为空（如数据变化后页码越界）自动回退到最后一页
      if (res.list.length === 0 && res.total > 0 && p > 1) {
        res = await getClients({
          page: Math.max(1, res.totalPages),
          pageSize: ps,
          keyword: kw || undefined,
          protocolVersion: version === 'all' ? undefined : version
        });
      }
      setClients(res.list);
      setTotal(res.total);
      setTotalPages(res.totalPages);
      setPage(res.page);
      setNow(Date.now());
    } catch (e) {
      setError(e instanceof Error ? e.message : '加载客户端列表失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchClients(1, DEFAULT_PAGE_SIZE, '', 'all');
    getMe().then((me) => setIsSuperuser(!!me.superuser)).catch(() => {});
  }, []);

  // 当前页存在未到期的过期时间时，每秒刷新时钟驱动倒计时；全部到期后自动停止
  useEffect(() => {
    const hasActiveCountdown = () => clients.some((c) => c.expireTime != null && c.expireTime > Date.now());
    if (!hasActiveCountdown()) return;
    const timer = window.setInterval(() => {
      const nowMs = Date.now();
      setNow(nowMs);
      // 某行倒计时结束：前端立即把仍为 OFFLINE 且已到期的会话标记为 EXPIRED（无需等后端刷新）
      setClients((prev) => {
        let changed = false;
        const next = prev.map((c) => {
          if (c.status === 'OFFLINE' && c.expireTime != null && c.expireTime <= nowMs) {
            changed = true;
            return { ...c, status: 'EXPIRED' as ClientStatus };
          }
          return c;
        });
        return changed ? next : prev;
      });
      setSelectedClient((prev) =>
        prev && prev.status === 'OFFLINE' && prev.expireTime != null && prev.expireTime <= nowMs
          ? { ...prev, status: 'EXPIRED' as ClientStatus }
          : prev
      );
      if (!hasActiveCountdown()) window.clearInterval(timer);
    }, 1000);
    return () => window.clearInterval(timer);
  }, [clients]);

  const handleSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const kw = searchTerm.trim();
    setAppliedKeyword(kw);
    fetchClients(1, pageSize, kw, protocolVersion);
  };

  const handleSearchChange = (value: string) => {
    setSearchTerm(value);
    if (value === '' && appliedKeyword !== '') {
      setAppliedKeyword('');
      fetchClients(1, pageSize, '', protocolVersion);
    }
  };

  const handleProtocolChange = (value: string) => {
    setProtocolVersion(value);
    fetchClients(1, pageSize, appliedKeyword, value);
  };

  const goPage = (target: number) => {
    if (loading) return;
    const maxPage = Math.max(1, totalPages);
    const next = Math.min(Math.max(1, target), maxPage);
    if (next === page) return;
    fetchClients(next, pageSize, appliedKeyword, protocolVersion);
  };

  const changePageSize = (size: number) => {
    setPageSize(size);
    fetchClients(1, size, appliedKeyword, protocolVersion);
  };

  const refresh = () => {
    fetchClients(page, pageSize, appliedKeyword, protocolVersion);
  };

  const openDisconnect = (client: ClientSession) => {
    setDisconnectError('');
    setDisconnectTarget(client);
  };

  const confirmDisconnect = async () => {
    if (!disconnectTarget) return;
    try {
      setDisconnecting(true);
      setDisconnectError('');
      await disconnectClient(disconnectTarget.clientId);
      setDisconnectTarget(null);
      // 等待服务端关闭 channel 并落库会话状态后再刷新列表
      await new Promise((resolve) => setTimeout(resolve, 300));
      await fetchClients(page, pageSize, appliedKeyword, protocolVersion);
    } catch (e) {
      setDisconnectError(e instanceof Error ? e.message : '断开连接失败');
    } finally {
      setDisconnecting(false);
    }
  };

  const openBlacklist = (client: ClientSession) => {
    setBlacklistError('');
    setBlacklistTarget(client);
    setBlacklistForm({
      type: 'CLIENT_ID',
      value: client.clientId || '',
      isPermanent: true,
      duration: 1,
      durationUnit: 'hours',
      reason: ''
    });
  };

  const switchBlacklistType = (type: BlacklistType) => {
    if (!blacklistTarget) return;
    setBlacklistError('');
    setBlacklistForm(prev => ({
      ...prev,
      type,
      value: clientBlacklistValue(blacklistTarget, type)
    }));
  };

  const confirmBlacklist = async () => {
    if (!blacklistTarget) return;
    const value = blacklistForm.value.trim();
    if (!value) {
      setBlacklistError('封禁值不能为空');
      return;
    }
    if (value.length > 128) {
      setBlacklistError('封禁值不能超过 128 个字符');
      return;
    }
    if (blacklistForm.type === 'IP' && !isValidIpSpec(value)) {
      setBlacklistError('请输入有效的 IP 地址或 CIDR 网段（如 192.168.1.1 或 192.168.1.0/24）');
      return;
    }
    if (!blacklistForm.isPermanent && (blacklistForm.duration <= 0 || blacklistForm.duration > 36500)) {
      setBlacklistError('封禁时长需在 1 ~ 36500 之间');
      return;
    }
    const payload: BlacklistEntryPayload = {
      type: blacklistForm.type,
      value,
      enabled: true,
      expireAt: blacklistForm.isPermanent
        ? 0
        : Date.now() + blacklistForm.duration * DURATION_MULTIPLIERS[blacklistForm.durationUnit],
      reason: blacklistForm.reason.trim() || null
    };
    try {
      setBlacklisting(true);
      setBlacklistError('');
      await createBlacklistEntry(payload);
      setBlacklistTarget(null);
      // 规则变更会异步踢掉在线会话，等待服务端处理后再刷新列表
      await new Promise((resolve) => setTimeout(resolve, 300));
      await fetchClients(page, pageSize, appliedKeyword, protocolVersion);
    } catch (e) {
      setBlacklistError(e instanceof Error ? e.message : '加入黑名单失败');
    } finally {
      setBlacklisting(false);
    }
  };

  const openDelete = (client: ClientSession) => {
    setDeleteError('');
    setDeleteTarget(client);
  };

  const confirmDelete = async () => {
    if (!deleteTarget) return;
    try {
      setDeleting(true);
      setDeleteError('');
      await deleteClient(deleteTarget.clientId);
      setDeleteTarget(null);
      setCleanExpiredNotice('');
      // 在线客户端的断连回调为异步，稍候再刷新列表避免状态短暂回写
      if (deleteTarget.status === 'ONLINE') {
        await new Promise((resolve) => setTimeout(resolve, 300));
      }
      await fetchClients(page, pageSize, appliedKeyword, protocolVersion);
    } catch (e) {
      setDeleteError(e instanceof Error ? e.message : '删除客户端失败');
    } finally {
      setDeleting(false);
    }
  };

  const confirmCleanExpired = async () => {
    try {
      setCleaningExpired(true);
      setCleanExpiredError('');
      const res = await cleanExpiredClients();
      setCleanExpiredTarget(false);
      setCleanExpiredNotice(`已清理 ${res.deleted} 个过期客户端`);
      await fetchClients(page, pageSize, appliedKeyword, protocolVersion);
    } catch (e) {
      setCleanExpiredError(e instanceof Error ? e.message : '一键清理过期客户端失败');
    } finally {
      setCleaningExpired(false);
    }
  };

  return (
    <div className="p-6">
      <div className="mb-6 flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-bold text-white">客户端管理</h1>
          <p className="text-slate-400 mt-1">查看 MQTT 客户端会话状态，默认按上线时间倒序</p>
        </div>
        <div className="flex items-center gap-2">
          <button
            onClick={() => { setCleanExpiredError(''); setCleanExpiredTarget(true); }}
            disabled={isSuperuser !== true || cleaningExpired}
            className="flex items-center gap-2 px-3 py-2 bg-red-600/20 hover:bg-red-600/30 border border-red-500/40 text-red-300 rounded-lg text-sm transition-colors disabled:opacity-40 disabled:cursor-not-allowed disabled:hover:bg-red-600/20"
            title={isSuperuser !== true ? '仅超级用户可操作' : '清理全集群所有已过期客户端会话'}
          >
            <Trash2 className={`w-4 h-4 ${cleaningExpired ? 'animate-pulse' : ''}`} />
            {cleaningExpired ? '清理中...' : '一键清理过期客户端'}
          </button>
          <button
            onClick={refresh}
            disabled={loading}
            className="flex items-center gap-2 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
          >
            <RefreshCw className={`w-4 h-4 ${loading ? 'animate-spin' : ''}`} />
            刷新
          </button>
        </div>
      </div>

      {cleanExpiredNotice && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-emerald-500/10 border border-emerald-500/30 rounded-lg text-emerald-300 text-sm">
          <CheckCircle2 className="w-4 h-4" />
          {cleanExpiredNotice}
          <button className="ml-auto hover:text-white" onClick={() => setCleanExpiredNotice('')}><X className="w-4 h-4" /></button>
        </div>
      )}

      {isSuperuser === false && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-amber-500/10 border border-amber-500/30 rounded-lg text-amber-300 text-sm">
          <Shield className="w-4 h-4" />
          当前账户不是超级用户，仅可查看客户端会话，无法断开连接、加入黑名单或删除客户端。
        </div>
      )}

      {error && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
          <AlertCircle className="w-4 h-4" />
          {error}
          <button className="ml-auto hover:text-white" onClick={() => setError('')}><X className="w-4 h-4" /></button>
        </div>
      )}

      <form onSubmit={handleSearch} className="mb-4 flex flex-wrap items-center gap-2">
        <div className="relative">
          <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400" />
          <input
            type="text"
            placeholder="按客户端ID或用户名模糊搜索，回车确认"
            value={searchTerm}
            onChange={(e) => handleSearchChange(e.target.value)}
            className="w-80 pl-9 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-400 focus:outline-none focus:border-blue-500"
          />
        </div>
        <div className="relative">
          <Filter className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400 pointer-events-none" />
          <select
            value={protocolVersion}
            onChange={(e) => handleProtocolChange(e.target.value)}
            disabled={loading}
            className="pl-9 pr-8 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white focus:outline-none focus:border-blue-500 appearance-none cursor-pointer"
          >
            <option value="all">所有协议版本</option>
            {PROTOCOL_OPTIONS.map(v => (
              <option key={v} value={v}>MQTT {v}</option>
            ))}
          </select>
        </div>
        <button
          type="submit"
          className="flex items-center gap-1 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors"
        >
          <Search className="w-4 h-4" />
          搜索
        </button>
      </form>

      <div className="bg-slate-800 rounded-xl border border-slate-700 overflow-hidden">
        <div className="overflow-x-auto">
          <table className="w-full">
            <thead className="bg-slate-900/50">
              <tr>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">客户端ID</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">用户名</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">协议版本</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">状态</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">上线时间</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">离线时间</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">过期时间</th>
                <th className="px-4 py-3 text-center text-sm font-medium text-slate-400">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-700">
              {!loading && clients.map((client) => {
                const meta = STATUS_META[client.status] ?? STATUS_META.EXPIRED;
                return (
                  <tr
                    key={client.clientId}
                    className="hover:bg-slate-700/50 cursor-pointer"
                    onClick={() => setSelectedClient(client)}
                  >
                    <td className="px-4 py-3">
                      <div className="flex items-center gap-2">
                        {client.status === 'ONLINE'
                          ? <Wifi className="w-4 h-4 text-emerald-400 flex-shrink-0" />
                          : <WifiOff className="w-4 h-4 text-slate-500 flex-shrink-0" />}
                        <span className="text-white font-medium">{client.clientId}</span>
                      </div>
                    </td>
                    <td className="px-4 py-3 text-slate-300">{client.username || '-'}</td>
                    <td className="px-4 py-3">
                      <span className="px-2 py-1 bg-blue-500/20 text-blue-400 rounded text-xs">
                        {client.protocolVersion}
                      </span>
                    </td>
                    <td className="px-4 py-3">
                      <span className={`inline-flex items-center gap-1.5 px-2 py-0.5 rounded text-xs ${meta.badge}`}>
                        <span className={`w-1.5 h-1.5 rounded-full ${meta.dot}`} />
                        {meta.label}
                      </span>
                    </td>
                    <td className="px-4 py-3 text-slate-400 text-sm whitespace-nowrap">{formatTime(client.onlineTime)}</td>
                    <td className="px-4 py-3 text-slate-400 text-sm whitespace-nowrap">{formatTime(client.offlineTime)}</td>
                    <td className="px-4 py-3 text-slate-400 text-sm whitespace-nowrap">{renderExpireTime(client.expireTime, now)}</td>
                    <td className="px-4 py-3">
                      <div className="flex items-center justify-center gap-2">
                        <button
                          onClick={(e) => {
                            e.stopPropagation();
                            navigate(`/monitor/clients/${encodeURIComponent(client.clientId)}`);
                          }}
                          className="p-2 text-blue-400 hover:bg-blue-500/20 rounded-lg transition-colors"
                          title="查看详情"
                        >
                          <Eye className="w-4 h-4" />
                        </button>
                        <button
                          onClick={(e) => {
                            e.stopPropagation();
                            openDisconnect(client);
                          }}
                          disabled={isSuperuser !== true || client.status !== 'ONLINE'}
                          className="p-2 text-red-400 hover:bg-red-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed disabled:hover:bg-transparent"
                          title={
                            isSuperuser !== true
                              ? '仅超级用户可操作'
                              : client.status !== 'ONLINE'
                                ? '客户端不在线，无法断开'
                                : '断开连接'
                          }
                        >
                          <Power className="w-4 h-4" />
                        </button>
                        <button
                          onClick={(e) => {
                            e.stopPropagation();
                            openBlacklist(client);
                          }}
                          disabled={isSuperuser !== true}
                          className="p-2 text-amber-400 hover:bg-amber-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed disabled:hover:bg-transparent"
                          title={isSuperuser !== true ? '仅超级用户可操作' : '加入黑名单'}
                        >
                          <Shield className="w-4 h-4" />
                        </button>
                        <button
                          onClick={(e) => {
                            e.stopPropagation();
                            openDelete(client);
                          }}
                          disabled={isSuperuser !== true}
                          className="p-2 text-rose-400 hover:bg-rose-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed disabled:hover:bg-transparent"
                          title={isSuperuser !== true ? '仅超级用户可操作' : '删除客户端'}
                        >
                          <Trash2 className="w-4 h-4" />
                        </button>
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>

        {loading && (
          <div className="text-center py-12 text-slate-500">加载中...</div>
        )}
        {!loading && clients.length === 0 && (
          <div className="text-center py-12 text-slate-500">
            <WifiOff className="w-12 h-12 mx-auto mb-3 opacity-50" />
            <p>{appliedKeyword || protocolVersion !== 'all' ? '暂无匹配的客户端' : '暂无客户端会话'}</p>
          </div>
        )}

        <div className="flex items-center justify-between px-4 py-3 border-t border-slate-700">
          <span className="text-slate-400 text-sm">
            共 {total} 条，第 {Math.max(1, page)}/{Math.max(1, totalPages)} 页
          </span>
          <div className="flex items-center gap-3">
            <select
              value={pageSize}
              onChange={(e) => changePageSize(Number(e.target.value))}
              disabled={loading}
              className="bg-slate-800 border border-slate-700 rounded-lg text-slate-300 text-sm px-2 py-1.5 focus:outline-none focus:border-blue-500"
            >
              {PAGE_SIZE_OPTIONS.map(size => (
                <option key={size} value={size}>{size} 条/页</option>
              ))}
            </select>
            <div className="flex items-center gap-1.5">
              <button
                onClick={() => goPage(page - 1)}
                disabled={loading || page <= 1}
                className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
                title="上一页"
              >
                <ChevronLeft className="w-4 h-4" />
              </button>
              {buildPageItems(Math.max(1, page), Math.max(1, totalPages)).map((item, idx) =>
                typeof item === 'number' ? (
                  <button
                    key={`page-${item}`}
                    onClick={() => goPage(item)}
                    disabled={loading}
                    className={`min-w-[32px] h-8 px-2 text-sm rounded-lg transition-colors disabled:cursor-not-allowed ${
                      item === page ? 'bg-blue-600 text-white' : 'text-slate-300 hover:bg-slate-700'
                    }`}
                    title={`第 ${item} 页`}
                  >
                    {item}
                  </button>
                ) : (
                  <span key={`ellipsis-${idx}`} className="px-1 text-slate-500 select-none">…</span>
                )
              )}
              <button
                onClick={() => goPage(page + 1)}
                disabled={loading || page >= Math.max(1, totalPages)}
                className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
                title="下一页"
              >
                <ChevronRight className="w-4 h-4" />
              </button>
            </div>
          </div>
        </div>
      </div>

      <AnimatePresence>
        {selectedClient && (
          <motion.div
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4"
            onClick={() => setSelectedClient(null)}
          >
            <motion.div
              initial={{ scale: 0.95, opacity: 0 }}
              animate={{ scale: 1, opacity: 1 }}
              exit={{ scale: 0.95, opacity: 0 }}
              className="bg-slate-800 rounded-xl border border-slate-700 max-w-2xl w-full max-h-[90vh] overflow-y-auto"
              onClick={(e) => e.stopPropagation()}
            >
              <div className="p-6 border-b border-slate-700 flex items-center justify-between">
                <div className="flex items-center gap-3">
                  <div className={`w-10 h-10 rounded-lg flex items-center justify-center ${
                    selectedClient.status === 'ONLINE' ? 'bg-emerald-500/20' : 'bg-slate-700'
                  }`}>
                    {selectedClient.status === 'ONLINE'
                      ? <Wifi className="w-5 h-5 text-emerald-400" />
                      : <WifiOff className="w-5 h-5 text-slate-400" />}
                  </div>
                  <div>
                    <h2 className="text-xl font-bold text-white">{selectedClient.clientId}</h2>
                    <p className="text-slate-400 text-sm flex items-center gap-1">
                      <Clock className="w-3 h-3" />
                      {STATUS_META[selectedClient.status]?.label ?? selectedClient.status}
                    </p>
                  </div>
                </div>
                <button
                  onClick={() => setSelectedClient(null)}
                  className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg transition-colors"
                >
                  <X className="w-5 h-5" />
                </button>
              </div>

              <div className="p-6">
                <div className="grid grid-cols-2 gap-4">
                  <DetailItem label="用户名" value={selectedClient.username || '-'} />
                  <DetailItem label="协议版本" value={`MQTT ${selectedClient.protocolVersion}`} />
                  <DetailItem label="状态" value={STATUS_META[selectedClient.status]?.label ?? selectedClient.status} />
                  <DetailItem label="Clean Start" value={selectedClient.cleanStart ? '是' : '否'} />
                  <DetailItem label="Keepalive" value={selectedClient.keepalive != null ? `${selectedClient.keepalive} 秒` : '-'} />
                  <DetailItem label="连接地址" value={selectedClient.address || '-'} />
                  <DetailItem label="所属节点" value={selectedClient.brokerId || '-'} />
                  <DetailItem label="上线时间" value={formatTime(selectedClient.onlineTime)} />
                  <DetailItem label="离线时间" value={formatTime(selectedClient.offlineTime)} />
                  <DetailItem label="过期时间" value={formatTime(selectedClient.expireTime)} />
                </div>
              </div>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>

      <AnimatePresence>
        {disconnectTarget && (
          <motion.div
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-[60] p-4"
            onClick={() => { if (!disconnecting) setDisconnectTarget(null); }}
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
                    确认断开客户端 <span className="text-white font-mono break-all">{disconnectTarget.clientId}</span> 的连接？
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
                  onClick={() => setDisconnectTarget(null)}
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

      <AnimatePresence>
        {blacklistTarget && (
          <motion.div
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-[60] p-4"
            onClick={() => { if (!blacklisting) setBlacklistTarget(null); }}
          >
            <motion.div
              initial={{ scale: 0.95, opacity: 0 }}
              animate={{ scale: 1, opacity: 1 }}
              exit={{ scale: 0.95, opacity: 0 }}
              className="bg-slate-800 rounded-xl border border-slate-700 max-w-lg w-full p-6 max-h-[90vh] overflow-y-auto"
              onClick={(e) => e.stopPropagation()}
            >
              <div className="flex items-center gap-3 mb-4">
                <div className="w-10 h-10 rounded-lg bg-amber-500/20 flex items-center justify-center flex-shrink-0">
                  <Shield className="w-5 h-5 text-amber-400" />
                </div>
                <div>
                  <h3 className="text-lg font-bold text-white">加入黑名单</h3>
                  <p className="text-slate-400 text-sm">
                    为客户端 <span className="text-white font-mono break-all">{blacklistTarget.clientId}</span> 添加封禁规则
                  </p>
                </div>
              </div>

              <form onSubmit={(e) => { e.preventDefault(); confirmBlacklist(); }} className="space-y-4">
                <div>
                  <label className="block text-slate-300 text-sm font-medium mb-1.5">封禁维度</label>
                  <select
                    value={blacklistForm.type}
                    onChange={(e) => switchBlacklistType(e.target.value as BlacklistType)}
                    disabled={blacklisting}
                    className="w-full px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-white text-sm focus:outline-none focus:border-blue-500 disabled:opacity-50"
                  >
                    <option value="CLIENT_ID">客户端ID</option>
                    <option value="USERNAME" disabled={!blacklistTarget.username}>
                      用户名{blacklistTarget.username ? '' : '（该客户端无用户名）'}
                    </option>
                    <option value="IP" disabled={!isValidIpSpec(extractIp(blacklistTarget.address))}>
                      IP地址/IP段{isValidIpSpec(extractIp(blacklistTarget.address)) ? '' : '（未获取到有效IP）'}
                    </option>
                  </select>
                </div>

                <div>
                  <label className="block text-slate-300 text-sm font-medium mb-1.5">封禁值</label>
                  <input
                    type="text"
                    value={blacklistForm.value}
                    onChange={(e) => setBlacklistForm(prev => ({ ...prev, value: e.target.value }))}
                    disabled={blacklisting}
                    placeholder={blacklistForm.type === 'IP' ? '精确 IP 或 CIDR，如 192.168.1.0/24' : '输入封禁值'}
                    className="w-full px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-white text-sm font-mono placeholder-slate-500 focus:outline-none focus:border-blue-500 disabled:opacity-50"
                  />
                  <p className="text-slate-500 text-xs mt-1">切换维度会自动带入该客户端对应的值，仍可手动修改</p>
                </div>

                <div className="flex items-center justify-between">
                  <label className="text-slate-300 text-sm font-medium">永久封禁</label>
                  <button
                    type="button"
                    disabled={blacklisting}
                    onClick={() => setBlacklistForm(prev => ({ ...prev, isPermanent: !prev.isPermanent }))}
                    className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors disabled:opacity-50 ${
                      blacklistForm.isPermanent ? 'bg-blue-500' : 'bg-slate-600'
                    }`}
                  >
                    <span
                      className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform ${
                        blacklistForm.isPermanent ? 'translate-x-6' : 'translate-x-1'
                      }`}
                    />
                  </button>
                </div>

                {!blacklistForm.isPermanent && (
                  <div className="grid grid-cols-2 gap-3">
                    <div>
                      <label className="block text-slate-300 text-sm font-medium mb-1.5">封禁时长</label>
                      <input
                        type="number"
                        min={1}
                        max={36500}
                        value={blacklistForm.duration}
                        onChange={(e) => setBlacklistForm(prev => ({ ...prev, duration: parseInt(e.target.value, 10) || 0 }))}
                        disabled={blacklisting}
                        className="w-full px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-white text-sm focus:outline-none focus:border-blue-500 disabled:opacity-50"
                      />
                    </div>
                    <div>
                      <label className="block text-slate-300 text-sm font-medium mb-1.5">单位</label>
                      <select
                        value={blacklistForm.durationUnit}
                        onChange={(e) => setBlacklistForm(prev => ({ ...prev, durationUnit: e.target.value as DurationUnit }))}
                        disabled={blacklisting}
                        className="w-full px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-white text-sm focus:outline-none focus:border-blue-500 disabled:opacity-50"
                      >
                        <option value="minutes">分钟</option>
                        <option value="hours">小时</option>
                        <option value="days">天</option>
                      </select>
                    </div>
                  </div>
                )}

                <div>
                  <label className="block text-slate-300 text-sm font-medium mb-1.5">封禁原因（可选）</label>
                  <input
                    type="text"
                    value={blacklistForm.reason}
                    onChange={(e) => setBlacklistForm(prev => ({ ...prev, reason: e.target.value }))}
                    disabled={blacklisting}
                    placeholder="记录封禁原因，便于审计"
                    className="w-full px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-white text-sm placeholder-slate-500 focus:outline-none focus:border-blue-500 disabled:opacity-50"
                  />
                </div>

                <p className="text-slate-400 text-xs leading-relaxed">
                  规则保存后同步至集群所有节点；若该客户端当前在线，将被立即踢下线，后续重连按 MQTT 版本返回拒绝码（5.0: 0x8A / 3.x: 0x05）。
                </p>

                {blacklistError && (
                  <div className="flex items-center gap-2 px-3 py-2 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
                    <AlertCircle className="w-4 h-4 flex-shrink-0" />
                    {blacklistError}
                  </div>
                )}

                <div className="flex justify-end gap-2 pt-1">
                  <button
                    type="button"
                    onClick={() => setBlacklistTarget(null)}
                    disabled={blacklisting}
                    className="px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
                  >
                    取消
                  </button>
                  <button
                    type="submit"
                    disabled={blacklisting}
                    className="px-4 py-2 bg-amber-600 hover:bg-amber-700 text-white rounded-lg text-sm transition-colors disabled:opacity-50"
                  >
                    {blacklisting ? '保存中...' : '确认加入黑名单'}
                  </button>
                </div>
              </form>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>

      <AnimatePresence>
        {deleteTarget && (
          <motion.div
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-[60] p-4"
            onClick={() => { if (!deleting) setDeleteTarget(null); }}
          >
            <motion.div
              initial={{ scale: 0.95, opacity: 0 }}
              animate={{ scale: 1, opacity: 1 }}
              exit={{ scale: 0.95, opacity: 0 }}
              className="bg-slate-800 rounded-xl border border-slate-700 max-w-md w-full p-6"
              onClick={(e) => e.stopPropagation()}
            >
              <div className="flex items-center gap-3 mb-4">
                <div className="w-10 h-10 rounded-lg bg-rose-500/20 flex items-center justify-center flex-shrink-0">
                  <Trash2 className="w-5 h-5 text-rose-400" />
                </div>
                <div>
                  <h3 className="text-lg font-bold text-white">删除客户端</h3>
                  <p className="text-slate-400 text-sm">
                    确认删除客户端 <span className="text-white font-mono break-all">{deleteTarget.clientId}</span>？
                  </p>
                </div>
              </div>
              <p className="text-slate-400 text-sm mb-4 leading-relaxed">
                {deleteTarget.status === 'ONLINE' && (
                  <span className="block text-amber-300 mb-1">该客户端当前在线，将先发送断连请求，再清理会话。</span>
                )}
                将清理该客户端的会话记录、订阅关系、离线消息、遗嘱缓存，以及该客户端的消息与流量统计（含订阅维度）；不会影响已发布的保留消息及节点/集群累计统计。删除后该客户端可重新连接建立新会话。
              </p>
              {deleteError && (
                <div className="mb-4 flex items-center gap-2 px-3 py-2 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
                  <AlertCircle className="w-4 h-4 flex-shrink-0" />
                  {deleteError}
                </div>
              )}
              <div className="flex justify-end gap-2">
                <button
                  onClick={() => setDeleteTarget(null)}
                  disabled={deleting}
                  className="px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
                >
                  取消
                </button>
                <button
                  onClick={confirmDelete}
                  disabled={deleting}
                  className="px-4 py-2 bg-rose-600 hover:bg-rose-700 text-white rounded-lg text-sm transition-colors disabled:opacity-50"
                >
                  {deleting ? '删除中...' : '确认删除'}
                </button>
              </div>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>

      <AnimatePresence>
        {cleanExpiredTarget && (
          <motion.div
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-[60] p-4"
            onClick={() => { if (!cleaningExpired) setCleanExpiredTarget(false); }}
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
                  <Trash2 className="w-5 h-5 text-red-400" />
                </div>
                <div>
                  <h3 className="text-lg font-bold text-white">一键清理过期客户端</h3>
                  <p className="text-slate-400 text-sm">清理全集群所有已过期的客户端会话</p>
                </div>
              </div>
              <p className="text-slate-400 text-sm mb-4 leading-relaxed">
                将扫描全集群会话缓存，仅删除状态为「过期」的客户端及其订阅关系、离线消息和遗嘱缓存；在线与未过期会话不受影响，保留消息与历史统计累计保持不变。
              </p>
              {cleanExpiredError && (
                <div className="mb-4 flex items-center gap-2 px-3 py-2 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
                  <AlertCircle className="w-4 h-4 flex-shrink-0" />
                  {cleanExpiredError}
                </div>
              )}
              <div className="flex justify-end gap-2">
                <button
                  onClick={() => setCleanExpiredTarget(false)}
                  disabled={cleaningExpired}
                  className="px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
                >
                  取消
                </button>
                <button
                  onClick={confirmCleanExpired}
                  disabled={cleaningExpired}
                  className="px-4 py-2 bg-red-600 hover:bg-red-700 text-white rounded-lg text-sm transition-colors disabled:opacity-50"
                >
                  {cleaningExpired ? '清理中...' : '确认清理'}
                </button>
              </div>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>
    </div>
  );
}

function DetailItem({ label, value }: { label: string; value: string }) {
  return (
    <div className="bg-slate-900/50 rounded-lg p-4">
      <p className="text-slate-400 text-sm mb-1">{label}</p>
      <p className="text-white font-medium break-all">{value}</p>
    </div>
  );
}
