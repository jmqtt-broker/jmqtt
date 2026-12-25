import React, { useState, useEffect } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import {
  FileText, Trash2, Plus, X, Clock, MessageSquare, Tag, Hash, Copy, CheckCircle2,
  AlertCircle, Search, User, ChevronLeft, ChevronRight, RefreshCw, Shield, Settings
} from 'lucide-react';
import type { RetainedMessage } from '../types/mqtt';
import { getRetainedMessages, publishRetainedMessage, deleteRetainedMessage, getMe } from '../api';
import PageSettingsDrawer, { type SettingsField } from './PageSettingsDrawer';

const SETTINGS_FIELDS: SettingsField[] = [
  {
    key: 'retainAvailable',
    label: '支持保留消息',
    description: '关闭后 Broker 不再保存新的保留消息，并在 CONNACK 中通告 Retain Available = 0',
    type: 'switch'
  }
];

const DEFAULT_PAGE_SIZE = 10;
const PAGE_SIZE_OPTIONS = [10, 20, 50];
const QOS_OPTIONS = [
  { value: 1, label: 'QoS 1 - 至少一次' },
  { value: 2, label: 'QoS 2 - 恰好一次' }
];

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

/** 根据发布时间与有效期计算剩余秒数（向上取整，最小为 0） */
function remainingSeconds(publishTime: number, expiryInterval: number, now: number): number {
  return Math.max(0, Math.ceil((publishTime + expiryInterval * 1000 - now) / 1000));
}

function decodeBase64ToBytes(base64: string): Uint8Array {
  const binary = atob(base64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return bytes;
}

/** 把用户按选定编码输入的载荷转成 Base64，供后端统一存储 */
function encodePayload(payload: string, encoding: 'plain' | 'base64' | 'hex'): string {
  if (encoding === 'base64') {
    const value = payload.trim();
    atob(value); // 校验合法性
    return value;
  }
  if (encoding === 'hex') {
    const clean = payload.replace(/\s/g, '');
    if (!/^[0-9a-fA-F]*$/.test(clean) || clean.length % 2 !== 0) {
      throw new Error('Hex 格式不正确，请输入偶数个十六进制字符');
    }
    let binary = '';
    for (let i = 0; i < clean.length; i += 2) {
      binary += String.fromCharCode(parseInt(clean.slice(i, i + 2), 16));
    }
    return btoa(binary);
  }
  const bytes = new TextEncoder().encode(payload);
  let binary = '';
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
}

/** 后端返回 Base64，按发布时选择的编码还原展示 */
function formatPayload(msg: RetainedMessage): string {
  if (!msg.payload) return '';
  try {
    if (msg.encoding === 'base64') return msg.payload;
    const bytes = decodeBase64ToBytes(msg.payload);
    if (msg.encoding === 'hex') {
      return Array.from(bytes).map(b => b.toString(16).padStart(2, '0')).join(' ');
    }
    return new TextDecoder('utf-8').decode(bytes);
  } catch {
    return msg.payload;
  }
}

export default function RetainedMessages() {
  const [messages, setMessages] = useState<RetainedMessage[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(DEFAULT_PAGE_SIZE);
  const [total, setTotal] = useState(0);
  const [totalPages, setTotalPages] = useState(0);
  const [topicFilter, setTopicFilter] = useState('');
  const [appliedTopic, setAppliedTopic] = useState('');
  const [clientFilter, setClientFilter] = useState('');
  const [appliedClient, setAppliedClient] = useState('');
  const [isSuperuser, setIsSuperuser] = useState<boolean | null>(null);
  const [selectedMessage, setSelectedMessage] = useState<RetainedMessage | null>(null);
  const [showDetailDrawer, setShowDetailDrawer] = useState(false);
  const [showSettingsDrawer, setShowSettingsDrawer] = useState(false);
  const [showCreateModal, setShowCreateModal] = useState(false);
  const [showDeleteConfirm, setShowDeleteConfirm] = useState(false);
  const [messageToDelete, setMessageToDelete] = useState<string | null>(null);
  const [publishing, setPublishing] = useState(false);
  const [publishError, setPublishError] = useState('');
  const [deleting, setDeleting] = useState(false);
  const [copiedField, setCopiedField] = useState<string | null>(null);
  const [now, setNow] = useState<number>(() => Date.now());
  const [newMessage, setNewMessage] = useState({
    topic: '',
    payload: '',
    qos: 1,
    encoding: 'plain' as 'plain' | 'base64' | 'hex'
  });

  const loadMessages = async (p: number = page, ps: number = pageSize, topic: string = appliedTopic, clientId: string = appliedClient) => {
    try {
      setLoading(true);
      setError('');
      let res = await getRetainedMessages({
        page: p,
        pageSize: ps,
        topic: topic || undefined,
        clientId: clientId || undefined
      });
      // 数据变化导致页码越界时自动回退
      if (res.list.length === 0 && res.total > 0 && p > 1) {
        res = await getRetainedMessages({
          page: Math.max(1, res.totalPages),
          pageSize: ps,
          topic: topic || undefined,
          clientId: clientId || undefined
        });
      }
      setMessages(res.list);
      setTotal(res.total);
      setTotalPages(res.totalPages);
      setPage(res.page);
    } catch (e) {
      setError(e instanceof Error ? e.message : '加载保留消息失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadMessages(1, DEFAULT_PAGE_SIZE, '', '');
    getMe().then(me => setIsSuperuser(!!me.superuser)).catch(() => {});
  }, []);

  // 详情抽屉打开且消息尚未过期时，每秒刷新时钟驱动倒计时；到期后停止
  useEffect(() => {
    if (!showDetailDrawer || !selectedMessage) return;
    const intervalSec = selectedMessage.messageExpiryInterval;
    if (intervalSec == null || intervalSec <= 0) return;
    const expireAt = selectedMessage.timestamp + intervalSec * 1000;
    if (expireAt <= Date.now()) return;
    const timer = window.setInterval(() => {
      const current = Date.now();
      setNow(current);
      if (expireAt <= current) window.clearInterval(timer);
    }, 1000);
    return () => window.clearInterval(timer);
  }, [showDetailDrawer, selectedMessage]);

  const handleSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const topic = topicFilter.trim();
    const clientId = clientFilter.trim();
    setAppliedTopic(topic);
    setAppliedClient(clientId);
    loadMessages(1, pageSize, topic, clientId);
  };

  const handleTopicChange = (value: string) => {
    setTopicFilter(value);
    if (value === '' && appliedTopic !== '') {
      setAppliedTopic('');
      loadMessages(1, pageSize, '', appliedClient);
    }
  };

  const handleClientChange = (value: string) => {
    setClientFilter(value);
    if (value === '' && appliedClient !== '') {
      setAppliedClient('');
      loadMessages(1, pageSize, appliedTopic, '');
    }
  };

  const goPage = (target: number) => {
    if (loading) return;
    const next = Math.min(Math.max(1, target), Math.max(1, totalPages));
    if (next === page) return;
    loadMessages(next, pageSize, appliedTopic, appliedClient);
  };

  const changePageSize = (size: number) => {
    setPageSize(size);
    loadMessages(1, size, appliedTopic, appliedClient);
  };

  const handleDelete = (topic: string) => {
    setMessageToDelete(topic);
    setShowDeleteConfirm(true);
  };

  const confirmDelete = async () => {
    if (!messageToDelete) return;
    try {
      setDeleting(true);
      setError('');
      await deleteRetainedMessage(messageToDelete);
      setShowDeleteConfirm(false);
      setMessageToDelete(null);
      if (selectedMessage?.topic === messageToDelete) {
        setSelectedMessage(null);
        setShowDetailDrawer(false);
      }
      await loadMessages(page, pageSize, appliedTopic, appliedClient);
    } catch (e) {
      setError(e instanceof Error ? e.message : '删除保留消息失败');
      setShowDeleteConfirm(false);
      setMessageToDelete(null);
    } finally {
      setDeleting(false);
    }
  };

  const handlePublish = async () => {
    try {
      setPublishing(true);
      setPublishError('');
      const topic = newMessage.topic.trim();
      if (!topic) throw new Error('Topic 不能为空');
      if (!newMessage.payload) throw new Error('消息内容不能为空');
      const payload = encodePayload(newMessage.payload, newMessage.encoding);
      await publishRetainedMessage({ topic, payload, encoding: newMessage.encoding, qos: newMessage.qos });
      setNewMessage({ topic: '', payload: '', qos: 1, encoding: 'plain' });
      setShowCreateModal(false);
      await loadMessages(1, pageSize, appliedTopic, appliedClient);
    } catch (e) {
      setPublishError(e instanceof Error ? e.message : '发布保留消息失败');
    } finally {
      setPublishing(false);
    }
  };

  const handleMessageClick = (msg: RetainedMessage) => {
    setNow(Date.now());
    setSelectedMessage(msg);
    setShowDetailDrawer(true);
  };

  const closeDetailDrawer = () => {
    setShowDetailDrawer(false);
    setTimeout(() => setSelectedMessage(null), 300);
  };

  const copyToClipboard = (text: string, field: string) => {
    navigator.clipboard.writeText(text);
    setCopiedField(field);
    setTimeout(() => setCopiedField(null), 2000);
  };

  return (
    <div className="p-6">
      <div className="flex items-center justify-between mb-6">
        <div className="flex items-center gap-3">
          <FileText className="w-6 h-6 text-amber-400" />
          <h1 className="text-2xl font-bold text-white">保留消息管理</h1>
        </div>
        <div className="flex items-center gap-2">
          <button
            onClick={() => loadMessages(page, pageSize, appliedTopic, appliedClient)}
            disabled={loading}
            className="flex items-center gap-2 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
          >
            <RefreshCw className={`w-4 h-4 ${loading ? 'animate-spin' : ''}`} />
            刷新
          </button>
          <button
            onClick={() => setShowSettingsDrawer(true)}
            title="保留消息配置"
            className="flex items-center gap-2 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors"
          >
            <Settings className="w-4 h-4" />
            设置
          </button>
          <button
            onClick={() => { setPublishError(''); setShowCreateModal(true); }}
            disabled={isSuperuser !== true}
            title={isSuperuser !== true ? '仅超级用户可发布保留消息' : '发布保留消息'}
            className="flex items-center gap-2 px-4 py-2 bg-blue-500 hover:bg-blue-600 text-white rounded-lg transition-colors disabled:opacity-40 disabled:cursor-not-allowed disabled:hover:bg-blue-500"
          >
            <Plus className="w-4 h-4" />
            发布保留消息
          </button>
        </div>
      </div>

      {isSuperuser === false && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-amber-500/10 border border-amber-500/30 rounded-lg text-amber-300 text-sm">
          <Shield className="w-4 h-4" />
          当前账户不是超级用户，仅可查看保留消息，无法发布或删除。
        </div>
      )}

      {error && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
          <AlertCircle className="w-4 h-4" />
          {error}
          <button className="ml-auto hover:text-white" onClick={() => setError('')}><X className="w-4 h-4" /></button>
        </div>
      )}

      <form onSubmit={handleSearch} className="mb-4 flex flex-wrap gap-2">
        <div className="flex-1 min-w-[220px] relative">
          <User className="absolute left-3 top-1/2 -translate-y-1/2 w-5 h-5 text-slate-400" />
          <input
            type="text"
            placeholder="搜索发布者 clientId，回车确认"
            value={clientFilter}
            onChange={(e) => handleClientChange(e.target.value)}
            className="w-full pl-10 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-500 focus:outline-none focus:border-amber-500"
          />
        </div>
        <div className="flex-1 min-w-[220px] relative">
          <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-5 h-5 text-slate-400" />
          <input
            type="text"
            placeholder="搜索 Topic，回车确认"
            value={topicFilter}
            onChange={(e) => handleTopicChange(e.target.value)}
            className="w-full pl-10 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-500 focus:outline-none focus:border-amber-500"
          />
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
            <thead className="bg-slate-900">
              <tr>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">主题</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">QoS</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">编码</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">发布时间</th>
                <th className="px-4 py-3 text-center text-sm font-medium text-slate-400">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-700">
              {!loading && messages.map((msg) => (
                <tr
                  key={msg.topic}
                  onClick={() => handleMessageClick(msg)}
                  className="cursor-pointer transition-colors hover:bg-slate-700/50"
                >
                  <td className="px-4 py-3 text-sm text-slate-300 font-mono break-all">{msg.topic}</td>
                  <td className="px-4 py-3">
                    <span className={`px-2 py-1 rounded text-xs font-medium ${
                      msg.qos === 2 ? 'bg-purple-500/20 text-purple-400' :
                      msg.qos === 1 ? 'bg-blue-500/20 text-blue-400' :
                      'bg-slate-500/20 text-slate-400'
                    }`}>
                      QoS {msg.qos}
                    </span>
                  </td>
                  <td className="px-4 py-3 text-sm text-slate-400">{msg.encoding}</td>
                  <td className="px-4 py-3 text-sm text-slate-400 whitespace-nowrap">{formatTime(msg.timestamp)}</td>
                  <td className="px-4 py-3 text-center">
                    <button
                      onClick={(e) => { e.stopPropagation(); handleDelete(msg.topic); }}
                      disabled={isSuperuser !== true}
                      className="p-2 text-slate-400 hover:text-red-400 transition-colors disabled:opacity-30 disabled:cursor-not-allowed disabled:hover:text-slate-400"
                      title={isSuperuser !== true ? '仅超级用户可删除' : '删除保留消息'}
                    >
                      <Trash2 className="w-4 h-4" />
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        {loading && <div className="text-center py-12 text-slate-500">加载中...</div>}
        {!loading && messages.length === 0 && (
          <div className="text-center py-12 text-slate-500">
            <FileText className="w-12 h-12 mx-auto mb-3 opacity-50" />
            <p>{appliedTopic || appliedClient ? '暂无匹配的保留消息' : '暂无保留消息'}</p>
          </div>
        )}

        <div className="flex items-center justify-between px-4 py-3 border-t border-slate-700">
          <span className="text-slate-400 text-sm">共 {total} 条，第 {Math.max(1, page)}/{Math.max(1, totalPages)} 页</span>
          <div className="flex items-center gap-3">
            <select
              value={pageSize}
              onChange={(e) => changePageSize(Number(e.target.value))}
              disabled={loading}
              className="bg-slate-800 border border-slate-700 rounded-lg text-slate-300 text-sm px-2 py-1.5 focus:outline-none focus:border-amber-500"
            >
              {PAGE_SIZE_OPTIONS.map(size => <option key={size} value={size}>{size} 条/页</option>)}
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
        {showDetailDrawer && selectedMessage && (
          <>
            <motion.div
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              exit={{ opacity: 0 }}
              onClick={closeDetailDrawer}
              className="fixed inset-0 bg-black/50 z-40"
            />
            <motion.div
              initial={{ x: '100%' }}
              animate={{ x: 0 }}
              exit={{ x: '100%' }}
              transition={{ type: 'spring', damping: 25, stiffness: 200 }}
              className="fixed right-0 top-0 h-full w-[480px] bg-slate-800 border-l border-slate-700 z-50 overflow-y-auto"
            >
              <div className="p-6">
                <div className="flex items-center justify-between mb-6">
                  <h3 className="text-lg font-semibold text-white">消息详情</h3>
                  <button
                    onClick={closeDetailDrawer}
                    className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg transition-colors"
                  >
                    <X className="w-5 h-5" />
                  </button>
                </div>
                <div className="space-y-4">
                  <div className="flex items-center gap-3">
                    <MessageSquare className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">主题:</span>
                    <span className="text-amber-400 font-mono break-all">{selectedMessage.topic}</span>
                  </div>
                  <div className="flex items-center gap-3">
                    <Tag className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">QoS:</span>
                    <span className="text-white">{selectedMessage.qos}</span>
                  </div>
                  <div className="flex items-center gap-3">
                    <Hash className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">编码:</span>
                    <span className="text-white">{selectedMessage.encoding}</span>
                  </div>
                  <div className="flex items-center gap-3">
                    <Clock className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">发布时间:</span>
                    <span className="text-white">{formatTime(selectedMessage.timestamp)}</span>
                  </div>
                  {selectedMessage.clientId && (
                    <div className="flex items-center gap-3">
                      <User className="w-4 h-4 text-slate-400" />
                      <span className="text-slate-400">发布者:</span>
                      <span className="text-white font-mono text-sm break-all">{selectedMessage.clientId}</span>
                    </div>
                  )}
                  <div className="flex items-center gap-3">
                    <AlertCircle className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">保留标志:</span>
                    <span className="text-white">{selectedMessage.retain ? '是' : '否'}</span>
                  </div>
                  {selectedMessage.payloadFormatIndicator !== undefined && (
                    <div className="flex items-center gap-3">
                      <FileText className="w-4 h-4 text-slate-400" />
                      <span className="text-slate-400">有效载荷指示器:</span>
                      <span className="text-white">{selectedMessage.payloadFormatIndicator ? '是' : '否'}</span>
                    </div>
                  )}
                  {selectedMessage.messageExpiryInterval != null && selectedMessage.messageExpiryInterval > 0 && (() => {
                    const expireAt = selectedMessage.timestamp + selectedMessage.messageExpiryInterval * 1000;
                    const remainSec = remainingSeconds(selectedMessage.timestamp, selectedMessage.messageExpiryInterval, now);
                    return (
                      <div className="flex items-center gap-3">
                        <Clock className="w-4 h-4 text-amber-400" />
                        <span className="text-slate-400">消息过期时间:</span>
                        {remainSec > 0 ? (
                          <span className="text-amber-400 font-mono" title={`过期时间：${formatTime(expireAt)}`}>
                            还剩 {remainSec} 秒
                          </span>
                        ) : (
                          <span className="text-slate-400">{formatTime(expireAt)}</span>
                        )}
                      </div>
                    );
                  })()}
                  {selectedMessage.contentType && (
                    <div className="flex items-center gap-3">
                      <Tag className="w-4 h-4 text-slate-400" />
                      <span className="text-slate-400">内容类型:</span>
                      <span className="text-white font-mono text-sm">{selectedMessage.contentType}</span>
                    </div>
                  )}
                  {selectedMessage.responseTopic && (
                    <div className="flex items-center gap-3">
                      <MessageSquare className="w-4 h-4 text-slate-400" />
                      <span className="text-slate-400">响应主题:</span>
                      <span className="text-cyan-400 font-mono text-sm break-all">{selectedMessage.responseTopic}</span>
                    </div>
                  )}
                  {selectedMessage.correlationData && (
                    <div className="flex items-center gap-3">
                      <Hash className="w-4 h-4 text-slate-400" />
                      <span className="text-slate-400">关联数据:</span>
                      <div className="flex items-center gap-2">
                        <span className="text-white font-mono text-sm break-all">{selectedMessage.correlationData}</span>
                        <button
                          onClick={() => copyToClipboard(selectedMessage.correlationData!, 'correlation')}
                          className="text-slate-500 hover:text-blue-400 transition-colors"
                        >
                          {copiedField === 'correlation' ? <CheckCircle2 className="w-4 h-4 text-emerald-400" /> : <Copy className="w-4 h-4" />}
                        </button>
                      </div>
                    </div>
                  )}
                  {selectedMessage.userProperties && selectedMessage.userProperties.length > 0 && (
                    <div>
                      <span className="text-slate-400 text-sm mb-2 block">用户属性:</span>
                      <div className="bg-slate-900/50 rounded-lg p-3 space-y-2">
                        {selectedMessage.userProperties.map((prop, index) => (
                          <div key={index} className="flex items-center justify-between">
                            <span className="text-slate-400 text-sm">{prop.key}</span>
                            <span className="text-white text-sm font-mono">{prop.value}</span>
                          </div>
                        ))}
                      </div>
                    </div>
                  )}
                  <div>
                    <span className="text-slate-400 text-sm mb-2 block">消息内容:</span>
                    <pre className="bg-slate-900 rounded-lg p-4 text-sm text-slate-300 font-mono overflow-auto max-h-64 whitespace-pre-wrap break-all">
                      {formatPayload(selectedMessage)}
                    </pre>
                  </div>
                </div>
              </div>
            </motion.div>
          </>
        )}
      </AnimatePresence>

      {showCreateModal && (
        <div className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4">
          <motion.div
            initial={{ opacity: 0, scale: 0.95 }}
            animate={{ opacity: 1, scale: 1 }}
            className="bg-slate-800 rounded-xl border border-slate-700 w-full max-w-lg max-h-[90vh] overflow-y-auto"
          >
            <div className="flex items-center justify-between p-4 border-b border-slate-700">
              <h3 className="text-lg font-semibold text-white">发布保留消息</h3>
              <button onClick={() => setShowCreateModal(false)} className="text-slate-400 hover:text-white"><X className="w-5 h-5" /></button>
            </div>
            <div className="p-4 space-y-4">
              <div>
                <label className="block text-sm text-slate-400 mb-1">Topic</label>
                <input
                  type="text"
                  value={newMessage.topic}
                  onChange={(e) => setNewMessage({ ...newMessage, topic: e.target.value })}
                  className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:border-blue-500 focus:outline-none"
                  placeholder="输入 topic（不支持通配符）..."
                />
              </div>
              <div>
                <label className="block text-sm text-slate-400 mb-1">QoS（保留消息不支持 QoS 0）</label>
                <select
                  value={newMessage.qos}
                  onChange={(e) => setNewMessage({ ...newMessage, qos: parseInt(e.target.value) })}
                  className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:border-blue-500 focus:outline-none"
                >
                  {QOS_OPTIONS.map(q => <option key={q.value} value={q.value}>{q.label}</option>)}
                </select>
              </div>
              <div>
                <label className="block text-sm text-slate-400 mb-1">编码</label>
                <select
                  value={newMessage.encoding}
                  onChange={(e) => setNewMessage({ ...newMessage, encoding: e.target.value as 'plain' | 'base64' | 'hex' })}
                  className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:border-blue-500 focus:outline-none"
                >
                  <option value="plain">Plain Text</option>
                  <option value="base64">Base64</option>
                  <option value="hex">Hex</option>
                </select>
              </div>
              <div>
                <label className="block text-sm text-slate-400 mb-1">Payload</label>
                <textarea
                  value={newMessage.payload}
                  onChange={(e) => setNewMessage({ ...newMessage, payload: e.target.value })}
                  className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:border-blue-500 focus:outline-none h-32 resize-none"
                  placeholder="输入消息内容..."
                />
              </div>
              {publishError && (
                <div className="flex items-center gap-2 px-3 py-2 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
                  <AlertCircle className="w-4 h-4 flex-shrink-0" />
                  {publishError}
                </div>
              )}
              <div className="flex justify-end gap-3 pt-2">
                <button onClick={() => setShowCreateModal(false)} className="px-4 py-2 text-slate-300 hover:text-white transition-colors">取消</button>
                <button
                  onClick={handlePublish}
                  disabled={publishing}
                  className="px-4 py-2 bg-blue-500 hover:bg-blue-600 text-white rounded-lg transition-colors disabled:opacity-50"
                >
                  {publishing ? '发布中...' : '发布'}
                </button>
              </div>
            </div>
          </motion.div>
        </div>
      )}

      {showDeleteConfirm && (
        <div className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4">
          <motion.div
            initial={{ opacity: 0, scale: 0.95 }}
            animate={{ opacity: 1, scale: 1 }}
            className="bg-slate-800 rounded-xl border border-slate-700 w-full max-w-md p-6"
          >
            <div className="flex items-center gap-3 mb-4">
              <AlertCircle className="w-6 h-6 text-red-400" />
              <h3 className="text-lg font-semibold text-white">确认删除</h3>
            </div>
            <p className="text-slate-300 mb-2">确定要删除这条保留消息吗？此操作不可恢复。</p>
            <p className="text-amber-400 font-mono text-sm break-all mb-6">{messageToDelete}</p>
            <p className="text-slate-400 text-sm mb-6">删除后会向当前订阅者推送空载荷消息，用于清除其本地保留状态。</p>
            <div className="flex justify-end gap-3">
              <button
                onClick={() => { setShowDeleteConfirm(false); setMessageToDelete(null); }}
                disabled={deleting}
                className="px-4 py-2 text-slate-300 hover:text-white transition-colors disabled:opacity-50"
              >
                取消
              </button>
              <button
                onClick={confirmDelete}
                disabled={deleting}
                className="px-4 py-2 bg-red-500 hover:bg-red-600 text-white rounded-lg transition-colors disabled:opacity-50"
              >
                {deleting ? '删除中...' : '删除'}
              </button>
            </div>
          </motion.div>
        </div>
      )}
      <PageSettingsDrawer
        open={showSettingsDrawer}
        title="保留消息设置"
        subtitle="与「MQTT 配置」中的保留消息开关等效，集群同步"
        fields={SETTINGS_FIELDS}
        readonly={isSuperuser !== true}
        onClose={() => setShowSettingsDrawer(false)}
      />
    </div>
  );
}
