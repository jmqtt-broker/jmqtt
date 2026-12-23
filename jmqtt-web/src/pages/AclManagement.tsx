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
  ChevronRight
} from 'lucide-react';
import {
  getAclRules,
  createAclRule,
  updateAclRule,
  deleteAclRule,
  setAclRuleEnabled,
  getMe,
  type AclRuleVO,
  type AclRulePayload
} from '../api';

const DEFAULT_FORM: AclRulePayload = {
  principalType: 'USERNAME',
  principal: '',
  action: 'PUBLISH',
  topicFilter: '',
  effect: 'ALLOW',
  priority: 10,
  enabled: true,
  remark: ''
};

const inputClass = 'w-full px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-white text-sm placeholder-slate-500 focus:outline-none focus:border-blue-500 disabled:opacity-50';
const selectClass = inputClass;

export default function AclManagement() {
  const [rules, setRules] = useState<AclRuleVO[]>([]);
  const [total, setTotal] = useState(0);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(10);
  const [keyword, setKeyword] = useState('');
  const [searchKeyword, setSearchKeyword] = useState('');
  const [principalTypeFilter, setPrincipalTypeFilter] = useState('');
  const [actionFilter, setActionFilter] = useState('');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [isSuperuser, setIsSuperuser] = useState(false);

  const [modalOpen, setModalOpen] = useState(false);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [copyMode, setCopyMode] = useState(false);
  const [form, setForm] = useState<AclRulePayload>(DEFAULT_FORM);
  const [saving, setSaving] = useState(false);
  const [formError, setFormError] = useState('');
  const [deleteId, setDeleteId] = useState<string | null>(null);
  const [togglingId, setTogglingId] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError('');
    try {
      const res = await getAclRules({
        page,
        pageSize,
        keyword: searchKeyword,
        principalType: principalTypeFilter,
        action: actionFilter
      });
      setRules(res.list || []);
      setTotal(res.total || 0);
    } catch (e: any) {
      setError(e?.message || '加载 ACL 规则失败');
    } finally {
      setLoading(false);
    }
  }, [page, pageSize, searchKeyword, principalTypeFilter, actionFilter]);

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

  const buildForm = (rule: AclRuleVO): AclRulePayload => ({
    principalType: rule.principalType,
    principal: rule.principal,
    action: rule.action,
    topicFilter: rule.topicFilter || '',
    effect: rule.effect,
    priority: rule.priority,
    enabled: rule.enabled,
    remark: rule.remark || ''
  });

  const openEdit = (rule: AclRuleVO) => {
    setEditingId(rule.id);
    setCopyMode(false);
    setForm(buildForm(rule));
    setFormError('');
    setModalOpen(true);
  };

  const openCopy = (rule: AclRuleVO) => {
    setEditingId(null);
    setCopyMode(true);
    setForm(buildForm(rule));
    setFormError('');
    setModalOpen(true);
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!form.principal.trim()) {
      setFormError('主体值不能为空');
      return;
    }
    if (form.action !== 'CONNECT' && !form.topicFilter?.trim()) {
      setFormError('主题过滤器不能为空');
      return;
    }
    setSaving(true);
    setFormError('');
    try {
      const payload: AclRulePayload = {
        ...form,
        principal: form.principal.trim(),
        topicFilter: form.action === 'CONNECT' ? null : form.topicFilter?.trim() || null
      };
      if (editingId) {
        await updateAclRule(editingId, payload);
      } else {
        await createAclRule(payload);
      }
      setModalOpen(false);
      await load();
    } catch (err: any) {
      setFormError(err?.message || '保存 ACL 规则失败');
    } finally {
      setSaving(false);
    }
  };

  const handleToggleEnabled = async (rule: AclRuleVO) => {
    setTogglingId(rule.id);
    setError('');
    try {
      await setAclRuleEnabled(rule.id, !rule.enabled);
      await load();
    } catch (e: any) {
      setError(e?.message || '更新规则状态失败');
    } finally {
      setTogglingId(null);
    }
  };

  const handleDelete = async () => {
    if (!deleteId) return;
    setError('');
    try {
      await deleteAclRule(deleteId);
      setDeleteId(null);
      await load();
    } catch (e: any) {
      setError(e?.message || '删除规则失败');
    }
  };

  return (
    <div className="p-6">
      <div className="flex items-center justify-between mb-3">
        <div className="flex items-center gap-3">
          <Shield className="w-6 h-6 text-blue-400" />
          <h1 className="text-2xl font-bold text-white">ACL 权限管理</h1>
        </div>
        {isSuperuser && (
          <button
            onClick={openAdd}
            className="flex items-center gap-2 px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white rounded-lg transition-colors text-sm"
          >
            <Plus className="w-4 h-4" />
            新增规则
          </button>
        )}
      </div>

      <p className="text-slate-400 text-sm mb-4">
        按 clientId 或 username 对 CONNECT / PUBLISH / SUBSCRIBE 授权；显式 DENY 优先于 ALLOW，同优先级按主题具体度排序，未命中时采用「ACL 默认允许」开关。主体值填 <code className="text-slate-300">*</code> 可匹配该类全部主体；主题过滤器支持 <code className="text-slate-300">${'{clientId}'}</code> 和 <code className="text-slate-300">${'{username}'}</code> 占位符，校验时替换为当前连接身份；订阅校验要求请求主题范围被授权范围完全包含。
      </p>

      {!isSuperuser && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-amber-500/10 border border-amber-500/30 rounded-lg text-amber-300 text-sm">
          <Shield className="w-4 h-4" />
          当前账户不是超级用户，仅可查看 ACL 规则，无法新增、编辑、启停或删除。
        </div>
      )}
      {error && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
          <AlertCircle className="w-4 h-4" />
          {error}
          <button className="ml-auto hover:text-white" onClick={() => setError('')}><X className="w-4 h-4" /></button>
        </div>
      )}

      <form
        onSubmit={(e) => { e.preventDefault(); setPage(1); setSearchKeyword(keyword); }}
        className="mb-4 flex flex-wrap items-center gap-2"
      >
        <input
          type="text"
          placeholder="搜索主体或主题过滤器"
          value={keyword}
          onChange={(e) => setKeyword(e.target.value)}
          className="w-64 px-3 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-400 focus:outline-none focus:border-blue-500 text-sm"
        />
        <select
          value={principalTypeFilter}
          onChange={(e) => { setPage(1); setPrincipalTypeFilter(e.target.value); }}
          className="px-3 py-2 bg-slate-800 border border-slate-700 rounded-lg text-slate-200 text-sm focus:outline-none focus:border-blue-500"
        >
          <option value="">全部主体类型</option>
          <option value="USERNAME">USERNAME</option>
          <option value="CLIENT_ID">CLIENT_ID</option>
        </select>
        <select
          value={actionFilter}
          onChange={(e) => { setPage(1); setActionFilter(e.target.value); }}
          className="px-3 py-2 bg-slate-800 border border-slate-700 rounded-lg text-slate-200 text-sm focus:outline-none focus:border-blue-500"
        >
          <option value="">全部动作</option>
          <option value="CONNECT">CONNECT</option>
          <option value="PUBLISH">PUBLISH</option>
          <option value="SUBSCRIBE">SUBSCRIBE</option>
        </select>
        <button
          type="submit"
          className="flex items-center gap-1 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors"
        >
          <Search className="w-4 h-4" />
          搜索
        </button>
      </form>

      <div className="bg-slate-800 rounded-xl border border-slate-700 overflow-hidden">
        <table className="w-full">
          <thead className="bg-slate-900">
            <tr>
              <th className="px-3 py-3 text-left text-sm font-medium text-slate-400">优先级</th>
              <th className="px-3 py-3 text-left text-sm font-medium text-slate-400">主体类型</th>
              <th className="px-3 py-3 text-left text-sm font-medium text-slate-400">主体</th>
              <th className="px-3 py-3 text-left text-sm font-medium text-slate-400">动作</th>
              <th className="px-3 py-3 text-left text-sm font-medium text-slate-400">效果</th>
              <th className="px-3 py-3 text-left text-sm font-medium text-slate-400">主题过滤器</th>
              <th className="px-3 py-3 text-left text-sm font-medium text-slate-400">状态</th>
              <th className="px-3 py-3 text-left text-sm font-medium text-slate-400">备注</th>
              <th className="px-3 py-3 text-center text-sm font-medium text-slate-400">操作</th>
            </tr>
          </thead>
          <tbody>
            {!loading && rules.map(rule => (
              <tr key={rule.id} className="border-t border-slate-700 hover:bg-slate-700/50">
                <td className="px-3 py-3 text-slate-200 font-mono text-sm">{rule.priority}</td>
                <td className="px-3 py-3 text-slate-400 text-sm">{rule.principalType}</td>
                <td className="px-3 py-3 text-white text-sm font-mono">{rule.principal}</td>
                <td className="px-3 py-3 text-slate-300 text-sm">{rule.action}</td>
                <td className="px-3 py-3">
                  <span className={`inline-flex px-2 py-0.5 rounded text-xs ${rule.effect === 'DENY' ? 'bg-red-500/15 text-red-400' : 'bg-emerald-500/15 text-emerald-400'}`}>
                    {rule.effect}
                  </span>
                </td>
                <td className="px-3 py-3 text-slate-300 text-sm font-mono">{rule.topicFilter || '-'}</td>
                <td className="px-3 py-3">
                  <span className={`inline-flex items-center gap-1.5 px-2 py-0.5 rounded text-xs ${rule.enabled ? 'bg-emerald-500/15 text-emerald-400' : 'bg-slate-600/40 text-slate-400'}`}>
                    <span className={`w-1.5 h-1.5 rounded-full ${rule.enabled ? 'bg-emerald-400' : 'bg-slate-500'}`} />
                    {rule.enabled ? '启用' : '禁用'}
                  </span>
                </td>
                <td className="px-3 py-3 text-slate-400 text-sm">{rule.remark || '-'}</td>
                <td className="px-3 py-3">
                  <div className="flex items-center justify-center gap-1">
                    <button
                      onClick={() => handleToggleEnabled(rule)}
                      disabled={!isSuperuser || togglingId === rule.id}
                      className={`p-2 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed ${
                        rule.enabled ? 'text-green-400 hover:bg-green-500/20' : 'text-slate-400 hover:bg-slate-600/40'
                      }`}
                      title={rule.enabled ? '点击禁用' : '点击启用'}
                    >
                      <Power className="w-4 h-4" />
                    </button>
                    <button
                      onClick={() => openCopy(rule)}
                      disabled={!isSuperuser}
                      className="p-2 text-blue-400 hover:bg-blue-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed"
                      title="复制"
                    >
                      <Copy className="w-4 h-4" />
                    </button>
                    <button
                      onClick={() => openEdit(rule)}
                      disabled={!isSuperuser}
                      className="p-2 text-amber-400 hover:bg-amber-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed"
                      title="编辑"
                    >
                      <Edit3 className="w-4 h-4" />
                    </button>
                    <button
                      onClick={() => { setDeleteId(rule.id); setError(''); }}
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
            {loading && (
              <tr><td colSpan={9} className="px-4 py-10 text-center text-slate-400 text-sm">正在加载 ACL 规则...</td></tr>
            )}
            {!loading && rules.length === 0 && (
              <tr><td colSpan={9} className="px-4 py-10 text-center text-slate-500 text-sm">暂无 ACL 规则</td></tr>
            )}
          </tbody>
        </table>
      </div>

      <div className="flex items-center justify-between mt-4 text-sm text-slate-400">
        <div>共 {total} 条规则</div>
        <div className="flex items-center gap-2">
          <select
            value={pageSize}
            onChange={(e) => { setPage(1); setPageSize(Number(e.target.value)); }}
            className="px-2 py-1 bg-slate-800 border border-slate-700 rounded text-slate-300 text-sm"
          >
            {[10, 20, 50, 100].map(s => <option key={s} value={s}>{s} 条/页</option>)}
          </select>
          <button
            onClick={() => setPage(p => Math.max(1, p - 1))}
            disabled={page <= 1}
            className="p-1.5 rounded bg-slate-800 hover:bg-slate-700 disabled:opacity-40"
          >
            <ChevronLeft className="w-4 h-4" />
          </button>
          <span>{page} / {totalPages}</span>
          <button
            onClick={() => setPage(p => Math.min(totalPages, p + 1))}
            disabled={page >= totalPages}
            className="p-1.5 rounded bg-slate-800 hover:bg-slate-700 disabled:opacity-40"
          >
            <ChevronRight className="w-4 h-4" />
          </button>
        </div>
      </div>

      {modalOpen && (
        <div className="fixed inset-0 bg-black/60 flex items-center justify-center z-50 p-4">
          <div className="bg-slate-800 border border-slate-700 rounded-xl w-full max-w-lg shadow-2xl">
            <div className="flex items-center justify-between px-6 py-4 border-b border-slate-700">
              <h2 className="text-lg font-semibold text-white">
                {editingId ? '编辑 ACL 规则' : copyMode ? '复制 ACL 规则' : '新增 ACL 规则'}
              </h2>
              <button onClick={() => setModalOpen(false)} className="text-slate-400 hover:text-white">
                <X className="w-5 h-5" />
              </button>
            </div>
            <form onSubmit={handleSubmit} className="p-6 space-y-4">
              {formError && (
                <div className="flex items-center gap-2 px-3 py-2 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
                  <AlertCircle className="w-4 h-4" />
                  {formError}
                </div>
              )}
              <div className="grid grid-cols-2 gap-4">
                <div>
                  <label className="block text-slate-300 text-sm mb-1">主体类型</label>
                  <select
                    value={form.principalType}
                    onChange={(e) => setForm(f => ({ ...f, principalType: e.target.value as AclRulePayload['principalType'] }))}
                    className={selectClass}
                  >
                    <option value="USERNAME">USERNAME</option>
                    <option value="CLIENT_ID">CLIENT_ID</option>
                  </select>
                </div>
                <div>
                  <label className="block text-slate-300 text-sm mb-1">主体值（* 表示全部）</label>
                  <input
                    type="text"
                    value={form.principal}
                    onChange={(e) => setForm(f => ({ ...f, principal: e.target.value }))}
                    placeholder="用户名或 clientId"
                    className={inputClass}
                  />
                </div>
                <div>
                  <label className="block text-slate-300 text-sm mb-1">动作</label>
                  <select
                    value={form.action}
                    onChange={(e) => setForm(f => ({
                      ...f,
                      action: e.target.value as AclRulePayload['action'],
                      topicFilter: e.target.value === 'CONNECT' ? '' : f.topicFilter
                    }))}
                    className={selectClass}
                  >
                    <option value="CONNECT">CONNECT（接入）</option>
                    <option value="PUBLISH">PUBLISH（发布）</option>
                    <option value="SUBSCRIBE">SUBSCRIBE（订阅）</option>
                  </select>
                </div>
                <div>
                  <label className="block text-slate-300 text-sm mb-1">效果</label>
                  <select
                    value={form.effect}
                    onChange={(e) => setForm(f => ({ ...f, effect: e.target.value as AclRulePayload['effect'] }))}
                    className={selectClass}
                  >
                    <option value="ALLOW">ALLOW（允许）</option>
                    <option value="DENY">DENY（拒绝）</option>
                  </select>
                </div>
              </div>
              <div>
                <label className="block text-slate-300 text-sm mb-1">主题过滤器</label>
                <input
                  type="text"
                  value={form.topicFilter || ''}
                  disabled={form.action === 'CONNECT'}
                  onChange={(e) => setForm(f => ({ ...f, topicFilter: e.target.value }))}
                  placeholder="例如 sensor/+、device/${clientId}/#、user/${username}/data"
                  className={inputClass}
                />
                {form.action === 'CONNECT' ? (
                  <p className="text-slate-500 text-xs mt-1">CONNECT 规则无需主题过滤器</p>
                ) : (
                  <p className="text-slate-500 text-xs mt-1">
                    支持占位符 ${'{clientId}'}、${'{username}'}；校验时按当前连接身份展开，身份缺失或含通配符时该规则不命中。
                  </p>
                )}
              </div>
              <div className="grid grid-cols-2 gap-4">
                <div>
                  <label className="block text-slate-300 text-sm mb-1">优先级（0~1000，越小越先）</label>
                  <input
                    type="number"
                    min={0}
                    max={1000}
                    value={form.priority}
                    onChange={(e) => setForm(f => ({ ...f, priority: parseInt(e.target.value, 10) || 0 }))}
                    className={inputClass}
                  />
                </div>
                <div className="flex items-end gap-2 pb-2">
                  <input
                    id="acl-enabled"
                    type="checkbox"
                    checked={!!form.enabled}
                    onChange={(e) => setForm(f => ({ ...f, enabled: e.target.checked }))}
                    className="w-4 h-4 accent-blue-500"
                  />
                  <label htmlFor="acl-enabled" className="text-slate-300 text-sm">启用该规则</label>
                </div>
              </div>
              <div>
                <label className="block text-slate-300 text-sm mb-1">备注</label>
                <input
                  type="text"
                  value={form.remark || ''}
                  onChange={(e) => setForm(f => ({ ...f, remark: e.target.value }))}
                  placeholder="可选"
                  className={inputClass}
                />
              </div>
              <div className="flex items-center justify-end gap-2 pt-2">
                <button
                  type="button"
                  onClick={() => setModalOpen(false)}
                  className="px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm"
                >
                  取消
                </button>
                <button
                  type="submit"
                  disabled={saving}
                  className="px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white rounded-lg text-sm disabled:opacity-50"
                >
                  {saving ? '保存中...' : '保存'}
                </button>
              </div>
            </form>
          </div>
        </div>
      )}

      {deleteId && (
        <div className="fixed inset-0 bg-black/60 flex items-center justify-center z-50 p-4">
          <div className="bg-slate-800 border border-slate-700 rounded-xl w-full max-w-sm p-6 shadow-2xl">
            <h2 className="text-lg font-semibold text-white mb-2">确认删除规则</h2>
            <p className="text-slate-400 text-sm mb-6">删除后规则立即从集群移除，并回收受影响的存量订阅。</p>
            <div className="flex justify-end gap-2">
              <button
                onClick={() => setDeleteId(null)}
                className="px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm"
              >
                取消
              </button>
              <button
                onClick={handleDelete}
                className="px-4 py-2 bg-red-600 hover:bg-red-700 text-white rounded-lg text-sm"
              >
                删除
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
