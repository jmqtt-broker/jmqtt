import React, { useCallback, useEffect, useState } from 'react';
import {
  Shield,
  Plus,
  Search,
  Edit3,
  Copy,
  Trash2,
  Power,
  AlertCircle,
  X,
  ChevronLeft,
  ChevronRight,
  Clock,
  Infinity as InfinityIcon,
  UserX,
  User,
  Globe,
  Filter
} from 'lucide-react';
import {
  getBlacklistEntries,
  createBlacklistEntry,
  updateBlacklistEntry,
  deleteBlacklistEntry,
  setBlacklistEntryEnabled,
  getMe,
  type BlacklistEntryVO,
  type BlacklistEntryPayload
} from '../api';

type BlacklistType = 'CLIENT_ID' | 'USERNAME' | 'IP';
type DurationUnit = 'minutes' | 'hours' | 'days';

interface FormState {
  type: BlacklistType;
  value: string;
  reason: string;
  enabled: boolean;
  isPermanent: boolean;
  duration: number;
  durationUnit: DurationUnit;
}

const DEFAULT_FORM: FormState = {
  type: 'CLIENT_ID',
  value: '',
  reason: '',
  enabled: true,
  isPermanent: true,
  duration: 1,
  durationUnit: 'hours'
};

const inputClass = 'w-full px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-white text-sm placeholder-slate-500 focus:outline-none focus:border-blue-500 disabled:opacity-50';
const selectClass = inputClass;

const TYPE_LABEL: Record<BlacklistType, string> = {
  CLIENT_ID: '客户端ID',
  USERNAME: '用户名',
  IP: 'IP地址'
};

const MULTIPLIERS: Record<DurationUnit, number> = {
  minutes: 60 * 1000,
  hours: 60 * 60 * 1000,
  days: 24 * 60 * 60 * 1000
};

function isValidIpv4(ip: string): boolean {
  const parts = ip.split('.');
  if (parts.length !== 4) return false;
  return parts.every(p => /^\d{1,3}$/.test(p) && Number(p) <= 255);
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

function formatRemaining(expireAt: number): string {
  if (!expireAt) return '永久';
  const diff = expireAt - Date.now();
  if (diff <= 0) return '已过期';
  const days = Math.floor(diff / 86400000);
  const hours = Math.floor((diff % 86400000) / 3600000);
  const minutes = Math.floor((diff % 3600000) / 60000);
  if (days > 0) return `${days}天 ${hours}小时`;
  if (hours > 0) return `${hours}小时 ${minutes}分`;
  if (minutes > 0) return `${minutes}分钟`;
  return '即将过期';
}

function formatTime(ts: number): string {
  return ts ? new Date(ts).toLocaleString() : '-';
}

export default function BlacklistManagement() {
  const [entries, setEntries] = useState<BlacklistEntryVO[]>([]);
  const [total, setTotal] = useState(0);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(10);
  const [keyword, setKeyword] = useState('');
  const [searchKeyword, setSearchKeyword] = useState('');
  const [typeFilter, setTypeFilter] = useState('');
  const [statusFilter, setStatusFilter] = useState('');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [isSuperuser, setIsSuperuser] = useState(false);

  const [modalOpen, setModalOpen] = useState(false);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [copyMode, setCopyMode] = useState(false);
  const [form, setForm] = useState<FormState>(DEFAULT_FORM);
  const [saving, setSaving] = useState(false);
  const [formError, setFormError] = useState('');
  const [deleteId, setDeleteId] = useState<string | null>(null);
  const [togglingId, setTogglingId] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError('');
    try {
      const res = await getBlacklistEntries({
        page,
        pageSize,
        keyword: searchKeyword,
        type: typeFilter,
        status: statusFilter
      });
      setEntries(res.list || []);
      setTotal(res.total || 0);
    } catch (e: any) {
      setError(e?.message || '加载黑名单失败');
    } finally {
      setLoading(false);
    }
  }, [page, pageSize, searchKeyword, typeFilter, statusFilter]);

  useEffect(() => {
    load();
  }, [load]);

  useEffect(() => {
    getMe().then(me => setIsSuperuser(!!me.superuser)).catch(() => setIsSuperuser(false));
  }, []);

  const totalPages = Math.max(1, Math.ceil(total / pageSize));

  const openAdd = () => {
    setEditingId(null);
    setCopyMode(false);
    setForm({ ...DEFAULT_FORM });
    setFormError('');
    setModalOpen(true);
  };

  const buildForm = (entry: BlacklistEntryVO): FormState => ({
    type: entry.type,
    value: entry.value,
    reason: entry.reason || '',
    enabled: entry.enabled,
    isPermanent: !entry.expireAt,
    duration: 1,
    durationUnit: 'hours'
  });

  const openEdit = (entry: BlacklistEntryVO) => {
    setEditingId(entry.id);
    setCopyMode(false);
    setForm(buildForm(entry));
    setFormError('');
    setModalOpen(true);
  };

  const openCopy = (entry: BlacklistEntryVO) => {
    setEditingId(null);
    setCopyMode(true);
    setForm(buildForm(entry));
    setFormError('');
    setModalOpen(true);
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const value = form.value.trim();
    if (!value) {
      setFormError('封禁值不能为空');
      return;
    }
    if (value.length > 128) {
      setFormError('封禁值不能超过 128 个字符');
      return;
    }
    if (form.type === 'IP' && !isValidIpSpec(value)) {
      setFormError('请输入有效的 IP 地址或 CIDR 网段（如 192.168.1.1 或 192.168.1.0/24）');
      return;
    }
    if (!form.isPermanent && (form.duration <= 0 || form.duration > 36500)) {
      setFormError('禁用时长需在 1 ~ 36500 之间');
      return;
    }
    const expireAt = form.isPermanent ? 0 : Date.now() + form.duration * MULTIPLIERS[form.durationUnit];
    const payload: BlacklistEntryPayload = {
      type: form.type,
      value,
      enabled: form.enabled,
      expireAt,
      reason: form.reason.trim() || null
    };
    setSaving(true);
    setFormError('');
    try {
      if (editingId) {
        await updateBlacklistEntry(editingId, payload);
      } else {
        await createBlacklistEntry(payload);
      }
      setModalOpen(false);
      await load();
    } catch (err: any) {
      setFormError(err?.message || '保存黑名单规则失败');
    } finally {
      setSaving(false);
    }
  };

  const handleToggleEnabled = async (entry: BlacklistEntryVO) => {
    setTogglingId(entry.id);
    try {
      await setBlacklistEntryEnabled(entry.id, !entry.enabled);
      await load();
    } catch (e: any) {
      setError(e?.message || '更新启停状态失败');
    } finally {
      setTogglingId(null);
    }
  };

  const handleDelete = async () => {
    if (!deleteId) return;
    try {
      await deleteBlacklistEntry(deleteId);
      setDeleteId(null);
      await load();
    } catch (e: any) {
      setError(e?.message || '删除黑名单规则失败');
    }
  };

  const renderTypeIcon = (type: string) => {
    if (type === 'CLIENT_ID') return <UserX className="w-4 h-4 text-amber-400" />;
    if (type === 'USERNAME') return <User className="w-4 h-4 text-blue-400" />;
    return <Globe className="w-4 h-4 text-purple-400" />;
  };

  return (
    <div className="p-6">
      <div className="mb-6 flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-bold text-white">黑名单管理</h1>
          <p className="text-slate-400 mt-1">按客户端ID、用户名或 IP（含 CIDR 网段）封禁连接，规则实时同步至集群全部节点并踢出在线会话</p>
        </div>
        <button
          onClick={openAdd}
          disabled={!isSuperuser}
          className="flex items-center gap-2 px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white rounded-lg transition-colors disabled:opacity-40 disabled:cursor-not-allowed"
        >
          <Plus className="w-4 h-4" />
          添加黑名单
        </button>
      </div>

      <div className="mb-6 flex flex-wrap gap-3">
        <div className="flex-1 min-w-[200px] relative">
          <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-5 h-5 text-slate-400" />
          <input
            type="text"
            placeholder="搜索封禁值或原因..."
            value={keyword}
            onChange={(e) => { setKeyword(e.target.value); setPage(1); }}
            onKeyDown={(e) => { if (e.key === 'Enter') { setSearchKeyword(keyword); setPage(1); } }}
            className="w-full pl-10 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-500 focus:outline-none focus:border-blue-500"
          />
        </div>
        <div className="relative">
          <Filter className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400" />
          <select
            value={typeFilter}
            onChange={(e) => { setTypeFilter(e.target.value); setPage(1); }}
            className="pl-9 pr-8 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white focus:outline-none focus:border-blue-500 appearance-none cursor-pointer"
          >
            <option value="">全部类型</option>
            <option value="CLIENT_ID">客户端ID</option>
            <option value="USERNAME">用户名</option>
            <option value="IP">IP地址</option>
          </select>
        </div>
        <select
          value={statusFilter}
          onChange={(e) => { setStatusFilter(e.target.value); setPage(1); }}
          className="px-3 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white focus:outline-none focus:border-blue-500 cursor-pointer"
        >
          <option value="">全部状态</option>
          <option value="active">生效中</option>
          <option value="disabled">已禁用</option>
          <option value="expired">已过期</option>
        </select>
        <button
          onClick={() => { setSearchKeyword(keyword); setPage(1); }}
          className="px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg transition-colors"
        >
          搜索
        </button>
      </div>

      {error && (
        <div className="mb-4 p-3 bg-red-500/10 border border-red-500/30 text-red-400 rounded-lg flex items-center gap-2 text-sm">
          <AlertCircle className="w-4 h-4" />
          {error}
        </div>
      )}

      <div className="bg-slate-800 rounded-xl border border-slate-700 overflow-hidden">
        <div className="overflow-x-auto">
          <table className="w-full">
            <thead className="bg-slate-900/50">
              <tr>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">类型</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">封禁值</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">状态</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">有效期</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">原因</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">创建人 / 时间</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-700">
              {entries.map(entry => (
                <tr key={entry.id} className="hover:bg-slate-700/50">
                  <td className="px-4 py-3">
                    <div className="flex items-center gap-2">
                      {renderTypeIcon(entry.type)}
                      <span className="text-slate-300 text-sm">{TYPE_LABEL[entry.type] || entry.type}</span>
                    </div>
                  </td>
                  <td className="px-4 py-3">
                    <span className="text-white font-mono text-sm">{entry.value}</span>
                  </td>
                  <td className="px-4 py-3">
                    <span className={`inline-flex px-2 py-1 rounded text-xs ${
                      entry.status === 'active' ? 'bg-red-500/20 text-red-400'
                        : entry.status === 'expired' ? 'bg-slate-600/40 text-slate-400'
                          : 'bg-amber-500/20 text-amber-400'
                    }`}>
                      {entry.status === 'active' ? '生效中' : entry.status === 'expired' ? '已过期' : '已禁用'}
                    </span>
                  </td>
                  <td className="px-4 py-3">
                    {!entry.expireAt ? (
                      <span className="inline-flex items-center gap-1 px-2 py-1 bg-red-500/20 text-red-400 rounded text-xs">
                        <InfinityIcon className="w-3 h-3" />永久
                      </span>
                    ) : (
                      <span className="inline-flex items-center gap-1 px-2 py-1 bg-amber-500/20 text-amber-400 rounded text-xs">
                        <Clock className="w-3 h-3" />{formatRemaining(entry.expireAt)}
                      </span>
                    )}
                  </td>
                  <td className="px-4 py-3 text-slate-300 text-sm max-w-[200px] truncate" title={entry.reason || ''}>
                    {entry.reason || '-'}
                  </td>
                  <td className="px-4 py-3 text-sm">
                    <div className="text-slate-300">{entry.createdBy || '-'}</div>
                    <div className="text-slate-500 text-xs">{formatTime(entry.createTime)}</div>
                  </td>
                  <td className="px-4 py-3">
                    <div className="flex items-center gap-1">
                      <button
                        onClick={() => handleToggleEnabled(entry)}
                        disabled={!isSuperuser || togglingId === entry.id}
                        className={`p-2 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed ${
                          entry.enabled ? 'text-emerald-400 hover:bg-emerald-500/20' : 'text-slate-400 hover:bg-slate-700'
                        }`}
                        title={entry.enabled ? '禁用' : '启用'}
                      >
                        <Power className="w-4 h-4" />
                      </button>
                      <button
                        onClick={() => openCopy(entry)}
                        disabled={!isSuperuser}
                        className="p-2 text-blue-400 hover:bg-blue-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed"
                        title="复制"
                      >
                        <Copy className="w-4 h-4" />
                      </button>
                      <button
                        onClick={() => openEdit(entry)}
                        disabled={!isSuperuser}
                        className="p-2 text-amber-400 hover:bg-amber-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed"
                        title="编辑"
                      >
                        <Edit3 className="w-4 h-4" />
                      </button>
                      <button
                        onClick={() => setDeleteId(entry.id)}
                        disabled={!isSuperuser}
                        className="p-2 text-red-400 hover:bg-red-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed"
                        title="删除"
                      >
                        <Trash2 className="w-4 h-4" />
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {!loading && entries.length === 0 && (
          <div className="text-center py-12 text-slate-500">
            <Shield className="w-12 h-12 mx-auto mb-3 opacity-50" />
            <p>暂无黑名单记录</p>
          </div>
        )}
        {loading && (
          <div className="flex items-center justify-center h-40">
            <div className="animate-spin rounded-full h-8 w-8 border-b-2 border-blue-500"></div>
          </div>
        )}
      </div>

      <div className="mt-4 flex items-center justify-between text-sm text-slate-400">
        <div>共 {total} 条规则</div>
        <div className="flex items-center gap-3">
          <select
            value={pageSize}
            onChange={(e) => { setPageSize(Number(e.target.value)); setPage(1); }}
            className="px-2 py-1 bg-slate-800 border border-slate-700 rounded text-white text-sm"
          >
            {[10, 20, 50].map(s => <option key={s} value={s}>{s} 条/页</option>)}
          </select>
          <button
            onClick={() => setPage(p => Math.max(1, p - 1))}
            disabled={page <= 1}
            className="p-1 hover:bg-slate-700 rounded disabled:opacity-30"
          >
            <ChevronLeft className="w-4 h-4" />
          </button>
          <span>{page} / {totalPages}</span>
          <button
            onClick={() => setPage(p => Math.min(totalPages, p + 1))}
            disabled={page >= totalPages}
            className="p-1 hover:bg-slate-700 rounded disabled:opacity-30"
          >
            <ChevronRight className="w-4 h-4" />
          </button>
        </div>
      </div>

      {modalOpen && (
        <>
          <div className="fixed inset-0 bg-black/60 backdrop-blur-sm z-50" onClick={() => setModalOpen(false)} />
          <div className="fixed inset-0 z-50 flex items-center justify-center p-4 pointer-events-none">
            <div className="w-full max-w-lg pointer-events-auto" onClick={(e) => e.stopPropagation()}>
              <form onSubmit={handleSubmit} className="bg-slate-800 rounded-2xl border border-slate-700 shadow-2xl overflow-hidden">
                <div className="p-6 border-b border-slate-700 flex items-center justify-between">
                  <div className="flex items-center gap-3">
                    <div className="w-10 h-10 rounded-full bg-red-500/20 flex items-center justify-center">
                      <Shield className="w-5 h-5 text-red-400" />
                    </div>
                    <h3 className="text-lg font-semibold text-white">
                      {editingId ? '编辑黑名单' : copyMode ? '复制黑名单' : '添加黑名单'}
                    </h3>
                  </div>
                  <button type="button" onClick={() => setModalOpen(false)} className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg">
                    <X className="w-5 h-5" />
                  </button>
                </div>

                <div className="p-6 space-y-4">
                  <div>
                    <label className="block text-sm font-medium text-slate-300 mb-2">封禁类型</label>
                    <select
                      value={form.type}
                      onChange={(e) => setForm({ ...form, type: e.target.value as BlacklistType })}
                      className={selectClass}
                    >
                      <option value="CLIENT_ID">客户端ID</option>
                      <option value="USERNAME">用户名</option>
                      <option value="IP">IP地址 / CIDR</option>
                    </select>
                  </div>

                  <div>
                    <label className="block text-sm font-medium text-slate-300 mb-2">封禁值</label>
                    <input
                      type="text"
                      value={form.value}
                      onChange={(e) => setForm({ ...form, value: e.target.value })}
                      placeholder={form.type === 'CLIENT_ID' ? '请输入客户端ID' : form.type === 'USERNAME' ? '请输入用户名' : '如 192.168.1.1 或 192.168.1.0/24'}
                      className={inputClass}
                    />
                  </div>

                  <div>
                    <label className="block text-sm font-medium text-slate-300 mb-2">封禁原因（可选）</label>
                    <input
                      type="text"
                      value={form.reason}
                      onChange={(e) => setForm({ ...form, reason: e.target.value })}
                      placeholder="请输入封禁原因"
                      className={inputClass}
                    />
                  </div>

                  <div>
                    <label className="block text-sm font-medium text-slate-300 mb-2">有效期</label>
                    <div className="flex gap-3 mb-3">
                      <button
                        type="button"
                        onClick={() => setForm({ ...form, isPermanent: false })}
                        className={`flex-1 px-4 py-2 rounded-lg border transition-all ${
                          !form.isPermanent
                            ? 'bg-blue-500/20 border-blue-500/50 text-blue-400'
                            : 'bg-slate-700/50 border-slate-600 text-slate-400 hover:bg-slate-700'
                        }`}
                      >
                        限时禁用
                      </button>
                      <button
                        type="button"
                        onClick={() => setForm({ ...form, isPermanent: true })}
                        className={`flex-1 px-4 py-2 rounded-lg border transition-all ${
                          form.isPermanent
                            ? 'bg-red-500/20 border-red-500/50 text-red-400'
                            : 'bg-slate-700/50 border-slate-600 text-slate-400 hover:bg-slate-700'
                        }`}
                      >
                        永久禁用
                      </button>
                    </div>
                    {!form.isPermanent && (
                      <div className="flex gap-2">
                        <input
                          type="number"
                          min={1}
                          value={form.duration}
                          onChange={(e) => setForm({ ...form, duration: parseInt(e.target.value, 10) || 1 })}
                          className={inputClass}
                        />
                        <select
                          value={form.durationUnit}
                          onChange={(e) => setForm({ ...form, durationUnit: e.target.value as DurationUnit })}
                          className="px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-white text-sm"
                        >
                          <option value="minutes">分钟</option>
                          <option value="hours">小时</option>
                          <option value="days">天</option>
                        </select>
                      </div>
                    )}
                  </div>

                  {formError && (
                    <p className="text-red-400 text-sm flex items-center gap-1">
                      <AlertCircle className="w-4 h-4" />{formError}
                    </p>
                  )}
                </div>

                <div className="px-6 py-4 bg-slate-800/50 border-t border-slate-700 flex justify-end gap-3">
                  <button
                    type="button"
                    onClick={() => setModalOpen(false)}
                    className="px-4 py-2 text-slate-400 hover:text-white transition-colors text-sm font-medium"
                  >
                    取消
                  </button>
                  <button
                    type="submit"
                    disabled={saving}
                    className="px-4 py-2 bg-red-500 hover:bg-red-600 disabled:opacity-50 text-white rounded-lg transition-colors text-sm font-medium flex items-center gap-2"
                  >
                    <Shield className="w-4 h-4" />
                    {saving ? '保存中...' : '确认保存'}
                  </button>
                </div>
              </form>
            </div>
          </div>
        </>
      )}

      {deleteId && (
        <>
          <div className="fixed inset-0 bg-black/60 backdrop-blur-sm z-50" onClick={() => setDeleteId(null)} />
          <div className="fixed inset-0 z-50 flex items-center justify-center p-4 pointer-events-none">
            <div className="w-full max-w-md pointer-events-auto" onClick={(e) => e.stopPropagation()}>
              <div className="bg-slate-800 rounded-2xl border border-slate-700 shadow-2xl overflow-hidden">
                <div className="p-6">
                  <div className="flex items-start gap-4">
                    <div className="w-12 h-12 rounded-full bg-emerald-500/20 flex items-center justify-center flex-shrink-0">
                      <Shield className="w-6 h-6 text-emerald-400" />
                    </div>
                    <div className="flex-1">
                      <h3 className="text-lg font-semibold text-white mb-2">确认移除黑名单</h3>
                      <p className="text-slate-400 text-sm">移除后对应客户端、用户名或 IP 将可以重新连接，确认继续吗？</p>
                    </div>
                  </div>
                </div>
                <div className="px-6 py-4 bg-slate-800/50 border-t border-slate-700 flex justify-end gap-3">
                  <button
                    onClick={() => setDeleteId(null)}
                    className="px-4 py-2 text-slate-400 hover:text-white transition-colors text-sm font-medium"
                  >
                    取消
                  </button>
                  <button
                    onClick={handleDelete}
                    className="px-4 py-2 bg-emerald-500 hover:bg-emerald-600 text-white rounded-lg transition-colors text-sm font-medium flex items-center gap-2"
                  >
                    <Shield className="w-4 h-4" />
                    确认移除
                  </button>
                </div>
              </div>
            </div>
          </div>
        </>
      )}
    </div>
  );
}
