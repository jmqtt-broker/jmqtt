import React, { useState, useEffect } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import { getUsers, createUser, updateUser, deleteUser, setUserEnabled, getMe } from '../api';
import type { MQTTUser } from '../types/mqtt';
import {
  Users, Trash2, Edit3, Plus, X, AlertCircle, ShieldCheck, Shield, Lock,
  Search, ChevronLeft, ChevronRight, Power
} from 'lucide-react';

const DEFAULT_PAGE_SIZE = 10;
const PAGE_SIZE_OPTIONS = [10, 20, 50];

type PageItem = number | 'ellipsis-left' | 'ellipsis-right';

/** 生成页码按钮序列：总页数 <= 7 全部展示，否则首尾 + 当前页前后各 1 页 + 省略号 */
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

export default function UserManagement() {
  const [users, setUsers] = useState<MQTTUser[]>([]);
  const [loading, setLoading] = useState(false);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(DEFAULT_PAGE_SIZE);
  const [total, setTotal] = useState(0);
  const [totalPages, setTotalPages] = useState(0);
  const [searchTerm, setSearchTerm] = useState('');
  const [appliedKeyword, setAppliedKeyword] = useState('');
  const [showModal, setShowModal] = useState(false);
  const [editingUser, setEditingUser] = useState<MQTTUser | null>(null);
  const [formData, setFormData] = useState({ username: '', password: '', superuser: false, remark: '' });
  const [showDeleteConfirm, setShowDeleteConfirm] = useState(false);
  const [userToDelete, setUserToDelete] = useState<string | null>(null);
  const [isSuperuser, setIsSuperuser] = useState(false);
  const [currentUsername, setCurrentUsername] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const [togglingUser, setTogglingUser] = useState<string | null>(null);

  useEffect(() => {
    getMe().then((me) => {
      setIsSuperuser(!!me.superuser);
      setCurrentUsername(me.username);
    }).catch(() => {});
    fetchUsers(1, DEFAULT_PAGE_SIZE, '');
  }, []);

  const fetchUsers = async (p: number, ps: number, kw: string) => {
    try {
      setLoading(true);
      setError('');
      let res = await getUsers({ page: p, pageSize: ps, keyword: kw || undefined });
      // 当前页被删空时（如删除末页最后一条）自动回退到最后一页
      if (res.list.length === 0 && res.total > 0 && p > 1) {
        res = await getUsers({ page: Math.max(1, res.totalPages), pageSize: ps, keyword: kw || undefined });
      }
      setUsers(res.list);
      setTotal(res.total);
      setTotalPages(res.totalPages);
      setPage(res.page);
    } catch (e) {
      setError(e instanceof Error ? e.message : '加载用户失败');
    } finally {
      setLoading(false);
    }
  };

  const handleSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const kw = searchTerm.trim();
    setAppliedKeyword(kw);
    fetchUsers(1, pageSize, kw);
  };

  const handleSearchChange = (value: string) => {
    setSearchTerm(value);
    // 清空输入框时自动回到全量列表第一页
    if (value === '' && appliedKeyword !== '') {
      setAppliedKeyword('');
      fetchUsers(1, pageSize, '');
    }
  };

  const goPage = (target: number) => {
    if (loading) return;
    const maxPage = Math.max(1, totalPages);
    const next = Math.min(Math.max(1, target), maxPage);
    if (next === page) return;
    fetchUsers(next, pageSize, appliedKeyword);
  };

  const changePageSize = (size: number) => {
    setPageSize(size);
    fetchUsers(1, size, appliedKeyword);
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError('');
    setBusy(true);
    try {
      if (editingUser) {
        const payload: { password?: string; superuser: boolean; remark: string } = {
          superuser: formData.superuser,
          remark: formData.remark
        };
        if (formData.password) payload.password = formData.password;
        await updateUser(editingUser.username, payload);
      } else {
        await createUser({
          username: formData.username,
          password: formData.password,
          superuser: formData.superuser,
          remark: formData.remark
        });
      }
      setShowModal(false);
      setEditingUser(null);
      setFormData({ username: '', password: '', superuser: false, remark: '' });
      await fetchUsers(page, pageSize, appliedKeyword);
    } catch (e) {
      setError(e instanceof Error ? e.message : '保存失败');
    } finally {
      setBusy(false);
    }
  };

  const confirmDelete = async () => {
    if (!userToDelete) return;
    setBusy(true);
    setError('');
    try {
      await deleteUser(userToDelete);
      await fetchUsers(page, pageSize, appliedKeyword);
      setShowDeleteConfirm(false);
      setUserToDelete(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : '删除失败');
    } finally {
      setBusy(false);
    }
  };

  const handleToggleEnabled = async (user: MQTTUser) => {
    if (!canManage(user)) return;
    if (user.enabled && isSelf(user)) {
      setError('不能禁用当前登录账户');
      return;
    }
    setTogglingUser(user.username);
    setError('');
    try {
      const updated = await setUserEnabled(user.username, !user.enabled);
      setUsers(prev => prev.map(u => (u.username === updated.username ? updated : u)));
    } catch (e) {
      setError(e instanceof Error ? e.message : (user.enabled ? '禁用失败' : '启用失败'));
    } finally {
      setTogglingUser(null);
    }
  };

  const openEdit = (user: MQTTUser) => {
    setEditingUser(user);
    setFormData({ username: user.username, password: '', superuser: user.superuser, remark: user.remark || '' });
    setError('');
    setShowModal(true);
  };

  const openAdd = () => {
    setEditingUser(null);
    setFormData({ username: '', password: '', superuser: false, remark: '' });
    setError('');
    setShowModal(true);
  };

  const canManage = (user: MQTTUser) => isSuperuser && !user.builtin;
  const isSelf = (user: MQTTUser) => user.username === currentUsername;

  return (
    <div className="p-6">
      <div className="flex items-center justify-between mb-4">
        <div className="flex items-center gap-3">
          <Users className="w-6 h-6 text-blue-400" />
          <h1 className="text-2xl font-bold text-white">用户管理</h1>
        </div>
        {isSuperuser && (
          <button
            onClick={openAdd}
            className="flex items-center gap-2 px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white rounded-lg transition-colors"
          >
            <Plus className="w-4 h-4" />
            添加用户
          </button>
        )}
      </div>

      {!isSuperuser && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-amber-500/10 border border-amber-500/30 rounded-lg text-amber-300 text-sm">
          <Shield className="w-4 h-4" />
          当前账户不是超级用户，仅可查看用户列表，无法新增、编辑或删除。
        </div>
      )}
      {error && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
          <AlertCircle className="w-4 h-4" />
          {error}
          <button className="ml-auto hover:text-white" onClick={() => setError('')}><X className="w-4 h-4" /></button>
        </div>
      )}

      <form onSubmit={handleSearch} className="mb-4 flex items-center gap-2">
        <input
          type="text"
          placeholder="搜索用户名，回车或点击搜索"
          value={searchTerm}
          onChange={(e) => handleSearchChange(e.target.value)}
          className="w-64 px-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-400 focus:outline-none focus:border-blue-500"
        />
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
              <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">用户名</th>
              <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">类型</th>
              <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">状态</th>
              <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">备注</th>
              <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">创建时间</th>
              <th className="px-4 py-3 text-center text-sm font-medium text-slate-400">操作</th>
            </tr>
          </thead>
          <tbody>
            {!loading && users.map(user => (
              <tr key={user.username} className="border-t border-slate-700 hover:bg-slate-700/50">
                <td className="px-4 py-3 text-white">
                  <div className="flex items-center gap-2">
                    {user.username}
                    {isSelf(user) && <span className="text-xs text-cyan-400">(我)</span>}
                  </div>
                </td>
                <td className="px-4 py-3">
                  {user.builtin ? (
                    <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-xs bg-blue-500/20 text-blue-300"><Lock className="w-3 h-3" />内置管理员</span>
                  ) : user.superuser ? (
                    <span className="inline-flex items-center gap-1 text-emerald-400"><ShieldCheck className="w-4 h-4" />超级用户</span>
                  ) : (
                    <span className="text-slate-500">普通用户</span>
                  )}
                </td>
                <td className="px-4 py-3">
                  <span className={`inline-flex items-center gap-1.5 px-2 py-0.5 rounded text-xs ${user.enabled ? 'bg-emerald-500/15 text-emerald-400' : 'bg-red-500/15 text-red-400'}`}>
                    <span className={`w-1.5 h-1.5 rounded-full ${user.enabled ? 'bg-emerald-400' : 'bg-red-400'}`} />
                    {user.enabled ? '启用' : '禁用'}
                  </span>
                </td>
                <td className="px-4 py-3 text-slate-400 text-sm">{user.remark || '-'}</td>
                <td className="px-4 py-3 text-slate-400 text-sm">{new Date(user.createTime).toLocaleString()}</td>
                <td className="px-4 py-3 text-center">
                  <div className="flex items-center justify-center gap-2">
                    <button
                      onClick={() => handleToggleEnabled(user)}
                      disabled={!canManage(user) || togglingUser === user.username || (user.enabled && isSelf(user))}
                      className={`p-2 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed ${
                        user.enabled
                          ? 'text-green-400 hover:bg-green-500/20'
                          : 'text-slate-400 hover:bg-slate-600/40'
                      }`}
                      title={
                        user.builtin ? '内置管理员不可禁用'
                          : !isSuperuser ? '仅超级用户可操作'
                          : (user.enabled && isSelf(user)) ? '不能禁用当前登录账户'
                          : user.enabled ? '点击禁用' : '点击启用'
                      }
                    >
                      <Power className="w-4 h-4" />
                    </button>
                    <button
                      onClick={() => openEdit(user)}
                      disabled={!canManage(user)}
                      className="p-2 text-amber-400 hover:bg-amber-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed"
                      title={user.builtin ? '内置管理员不可编辑' : '编辑'}
                    >
                      <Edit3 className="w-4 h-4" />
                    </button>
                    <button
                      onClick={() => { setUserToDelete(user.username); setShowDeleteConfirm(true); setError(''); }}
                      disabled={!canManage(user)}
                      className="p-2 text-red-400 hover:bg-red-500/20 rounded-lg transition-colors disabled:opacity-30 disabled:cursor-not-allowed"
                      title={user.builtin ? '内置管理员不可删除' : '删除'}
                    >
                      <Trash2 className="w-4 h-4" />
                    </button>
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {loading ? (
          <div className="text-center py-12 text-slate-500">加载中...</div>
        ) : users.length === 0 && (
          <div className="text-center py-12 text-slate-500">
            <Users className="w-12 h-12 mx-auto mb-3 opacity-50" />
            <p>{appliedKeyword ? '未找到匹配的用户' : '暂无用户'}</p>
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
                      item === page
                        ? 'bg-blue-600 text-white'
                        : 'text-slate-300 hover:bg-slate-700'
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
        {showModal && (
          <motion.div initial={{ opacity: 0 }} animate={{ opacity: 1 }} exit={{ opacity: 0 }} className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4">
            <motion.div initial={{ scale: 0.9 }} animate={{ scale: 1 }} exit={{ scale: 0.9 }} className="bg-slate-800 rounded-xl border border-slate-700 w-full max-w-md">
              <div className="flex items-center justify-between p-4 border-b border-slate-700">
                <h2 className="text-xl font-bold text-white">{editingUser ? '编辑用户' : '添加用户'}</h2>
                <button onClick={() => setShowModal(false)} className="text-slate-400 hover:text-white">
                  <X className="w-5 h-5" />
                </button>
              </div>
              <form onSubmit={handleSubmit} className="p-4 space-y-4">
                {error && <p className="text-red-400 text-sm">{error}</p>}
                <div>
                  <label className="block text-slate-300 mb-2 text-sm">用户名</label>
                  <input
                    type="text"
                    value={formData.username}
                    onChange={(e) => setFormData({ ...formData, username: e.target.value })}
                    disabled={!!editingUser}
                    className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 disabled:opacity-60"
                    required
                  />
                </div>
                <div>
                  <label className="block text-slate-300 mb-2 text-sm">密码 {editingUser && '(留空不修改)'}</label>
                  <input
                    type="password"
                    value={formData.password}
                    onChange={(e) => setFormData({ ...formData, password: e.target.value })}
                    className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500"
                    required={!editingUser}
                  />
                </div>
                <div>
                  <label className="block text-slate-300 mb-2 text-sm">备注</label>
                  <input
                    type="text"
                    value={formData.remark}
                    onChange={(e) => setFormData({ ...formData, remark: e.target.value })}
                    className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500"
                  />
                </div>
                <div className="flex items-center">
                  <input
                    type="checkbox"
                    checked={formData.superuser}
                    onChange={(e) => setFormData({ ...formData, superuser: e.target.checked })}
                    className="mr-2 w-4 h-4 rounded border-slate-600 bg-slate-700 text-blue-500 focus:ring-blue-500"
                  />
                  <label className="text-slate-300 text-sm">超级用户（可管理用户）</label>
                </div>
                <div className="flex justify-end gap-3 pt-2">
                  <button type="button" onClick={() => setShowModal(false)} className="px-4 py-2 text-slate-300 hover:text-white transition-colors">取消</button>
                  <button type="submit" disabled={busy} className="px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white rounded-lg transition-colors disabled:opacity-60">保存</button>
                </div>
              </form>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>

      <AnimatePresence>
        {showDeleteConfirm && (
          <motion.div initial={{ opacity: 0 }} animate={{ opacity: 1 }} exit={{ opacity: 0 }} className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4">
            <motion.div initial={{ scale: 0.95 }} animate={{ scale: 1 }} exit={{ scale: 0.95 }} className="bg-slate-800 rounded-xl border border-slate-700 w-full max-w-md p-6">
              <div className="flex items-center gap-3 mb-4">
                <AlertCircle className="w-6 h-6 text-red-400" />
                <h3 className="text-lg font-semibold text-white">确认删除</h3>
              </div>
              <p className="text-slate-300 mb-6">确定要删除用户「{userToDelete}」吗？此操作不可恢复。</p>
              {error && <p className="text-red-400 text-sm mb-4">{error}</p>}
              <div className="flex justify-end gap-3">
                <button
                  onClick={() => { setShowDeleteConfirm(false); setUserToDelete(null); }}
                  className="px-4 py-2 text-slate-300 hover:text-white transition-colors"
                >
                  取消
                </button>
                <button
                  onClick={confirmDelete}
                  disabled={busy}
                  className="px-4 py-2 bg-red-500 hover:bg-red-600 text-white rounded-lg transition-colors disabled:opacity-60"
                >
                  删除
                </button>
              </div>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>
    </div>
  );
}
