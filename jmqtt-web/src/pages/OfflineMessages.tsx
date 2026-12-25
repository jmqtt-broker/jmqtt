import React, { useState, useEffect } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import {
  Inbox, Trash2, X, Clock, User, MessageSquare, AlertCircle, Tag, Hash, Copy,
  CheckCircle2, FileText, Search, ChevronLeft, ChevronRight, RefreshCw, Shield, Eraser, Send, Settings
} from 'lucide-react';
import type { OfflineMessage } from '../types/mqtt';
import { getOfflineMessages, deleteOfflineMessage, clearOfflineMessages, getMe } from '../api';
import PageSettingsDrawer, { type SettingsField } from './PageSettingsDrawer';

const SETTINGS_FIELDS: SettingsField[] = [
  {
    key: 'maxOfflineMsgNum',
    label: '单客户端最大离线消息数',
    description: '超过上限时自动裁剪最早的消息；调低上限后在新消息入库时生效',
    type: 'number',
    min: 1,
    max: 1000000,
    unit: '条'
  },
  {
    key: 'defaultSessionTimeout',
    label: '会话过期间隔',
    description: '客户端断开后会话与离线消息的保留时长，0 表示永不过期',
    type: 'number',
    min: 0,
    max: 2147483647,
    unit: '秒'
  }
];

const DEFAULT_PAGE_SIZE = 10;
const PAGE_SIZE_OPTIONS = [10, 20, 50];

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

/** 根据过期时刻与当前时间计算剩余秒数（向上取整，最小为 0） */
function remainingSeconds(expiryTime: number, now: number): number {
  return Math.max(0, Math.ceil((expiryTime - now) / 1000));
}

/** Base64 载荷还原为文本；非 UTF-8 文本时回退为 hex 展示 */
function formatPayload(payload: string): string {
  if (!payload) return '';
  try {
    const binary = atob(payload);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
    const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
    if (/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/.test(text)) throw new Error('binary payload');
    return text;
  } catch {
    try {
      const binary = atob(payload);
      return Array.from(binary).map(c => c.charCodeAt(0).toString(16).padStart(2, '0')).join(' ');
    } catch {
      return payload;
    }
  }
}

export default function OfflineMessages() {
  const [messages, setMessages] = useState<OfflineMessage[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(DEFAULT_PAGE_SIZE);
  const [total, setTotal] = useState(0);
  const [totalPages, setTotalPages] = useState(0);
  const [clientFilter, setClientFilter] = useState('');
  const [appliedClient, setAppliedClient] = useState('');
  const [topicFilter, setTopicFilter] = useState('');
  const [appliedTopic, setAppliedTopic] = useState('');
  const [isSuperuser, setIsSuperuser] = useState<boolean | null>(null);
  const [selectedMessage, setSelectedMessage] = useState<OfflineMessage | null>(null);
  const [showDetailDrawer, setShowDetailDrawer] = useState(false);
  const [showSettingsDrawer, setShowSettingsDrawer] = useState(false);
  const [showDeleteConfirm, setShowDeleteConfirm] = useState(false);
  const [showClearConfirm, setShowClearConfirm] = useState(false);
  const [messageToDelete, setMessageToDelete] = useState<OfflineMessage | null>(null);
  const [clientToClear, setClientToClear] = useState<string | null>(null);
  const [deleting, setDeleting] = useState(false);
  const [copiedField, setCopiedField] = useState<string | null>(null);
  const [now, setNow] = useState<number>(() => Date.now());

  const loadMessages = async (
    p: number = page,
    ps: number = pageSize,
    clientId: string = appliedClient,
    topic: string = appliedTopic
  ) => {
    try {
      setLoading(true);
      setError('');
      let res = await getOfflineMessages({
        page: p,
        pageSize: ps,
        clientId: clientId || undefined,
        topic: topic || undefined
      });
      // 数据变化导致页码越界时自动回退
      if (res.list.length === 0 && res.total > 0 && p > 1) {
        res = await getOfflineMessages({
          page: Math.max(1, res.totalPages),
          pageSize: ps,
          clientId: clientId || undefined,
          topic: topic || undefined
        });
      }
      setMessages(res.list);
      setTotal(res.total);
      setTotalPages(res.totalPages);
      setPage(res.page);
    } catch (e) {
      setError(e instanceof Error ? e.message : '加载离线消息失败');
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
    if (!showDetailDrawer || !selectedMessage?.expiryTime) return;
    if (selectedMessage.expiryTime <= Date.now()) return;
    const timer = window.setInterval(() => {
      const current = Date.now();
      setNow(current);
      if ((selectedMessage.expiryTime ?? 0) <= current) window.clearInterval(timer);
    }, 1000);
    return () => window.clearInterval(timer);
  }, [showDetailDrawer, selectedMessage]);

  const handleSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const clientId = clientFilter.trim();
    const topic = topicFilter.trim();
    setAppliedClient(clientId);
    setAppliedTopic(topic);
    loadMessages(1, pageSize, clientId, topic);
  };

  const handleClientChange = (value: string) => {
    setClientFilter(value);
    if (value === '' && appliedClient !== '') {
      setAppliedClient('');
      loadMessages(1, pageSize, '', appliedTopic);
    }
  };

  const handleTopicChange = (value: string) => {
    setTopicFilter(value);
    if (value === '' && appliedTopic !== '') {
      setAppliedTopic('');
      loadMessages(1, pageSize, appliedClient, '');
    }
  };

  const goPage = (target: number) => {
    if (loading) return;
    const next = Math.min(Math.max(1, target), Math.max(1, totalPages));
    if (next === page) return;
    loadMessages(next, pageSize, appliedClient, appliedTopic);
  };

  const changePageSize = (size: number) => {
    setPageSize(size);
    loadMessages(1, size, appliedClient, appliedTopic);
  };

  const handleMessageClick = (msg: OfflineMessage) => {
    setNow(Date.now());
    setSelectedMessage(msg);
    setShowDetailDrawer(true);
  };

  const closeDetailDrawer = () => {
    setShowDetailDrawer(false);
    setTimeout(() => setSelectedMessage(null), 300);
  };

  const handleDelete = (msg: OfflineMessage) => {
    setMessageToDelete(msg);
    setShowDeleteConfirm(true);
  };

  const confirmDelete = async () => {
    if (!messageToDelete) return;
    try {
      setDeleting(true);
      setError('');
      await deleteOfflineMessage(messageToDelete.clientId, messageToDelete.index);
      setShowDeleteConfirm(false);
      setMessageToDelete(null);
      if (selectedMessage?.clientId === messageToDelete.clientId && selectedMessage?.index === messageToDelete.index) {
        setSelectedMessage(null);
        setShowDetailDrawer(false);
      }
      await loadMessages(page, pageSize, appliedClient, appliedTopic);
    } catch (e) {
      setError(e instanceof Error ? e.message : '删除离线消息失败');
      setShowDeleteConfirm(false);
      setMessageToDelete(null);
    } finally {
      setDeleting(false);
    }
  };

  const handleClearClient = (clientId: string) => {
    setClientToClear(clientId);
    setShowClearConfirm(true);
  };

  const confirmClearClient = async () => {
    if (!clientToClear) return;
    try {
      setDeleting(true);
      setError('');
      await clearOfflineMessages(clientToClear);
      setShowClearConfirm(false);
      setClientToClear(null);
      if (selectedMessage?.clientId === clientToClear) {
        setSelectedMessage(null);
        setShowDetailDrawer(false);
      }
      await loadMessages(page, pageSize, appliedClient, appliedTopic);
    } catch (e) {
      setError(e instanceof Error ? e.message : '清空离线消息失败');
      setShowClearConfirm(false);
      setClientToClear(null);
    } finally {
      setDeleting(false);
    }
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
          <Inbox className="w-6 h-6 text-cyan-400" />
          <h1 className="text-2xl font-bold text-white">离线消息管理</h1>
        </div>
        <div className="flex items-center gap-2">
          <button
            onClick={() => loadMessages(page, pageSize, appliedClient, appliedTopic)}
            disabled={loading}
            className="flex items-center gap-2 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors disabled:opacity-50"
          >
            <RefreshCw className={`w-4 h-4 ${loading ? 'animate-spin' : ''}`} />
            刷新
          </button>
          <button
            onClick={() => setShowSettingsDrawer(true)}
            title="离线消息配置"
            className="flex items-center gap-2 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors"
          >
            <Settings className="w-4 h-4" />
            设置
          </button>
        </div>
      </div>

      {isSuperuser === false && (
        <div className="mb-4 flex items-center gap-2 px-4 py-3 bg-amber-500/10 border border-amber-500/30 rounded-lg text-amber-300 text-sm">
          <Shield className="w-4 h-4" />
          当前账户不是超级用户，仅可查看离线消息，无法删除或清空。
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
            placeholder="搜索客户端ID，回车确认"
            value={clientFilter}
            onChange={(e) => handleClientChange(e.target.value)}
            className="w-full pl-10 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-500 focus:outline-none focus:border-cyan-500"
          />
        </div>
        <div className="flex-1 min-w-[220px] relative">
          <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-5 h-5 text-slate-400" />
          <input
            type="text"
            placeholder="搜索 Topic，回车确认"
            value={topicFilter}
            onChange={(e) => handleTopicChange(e.target.value)}
            className="w-full pl-10 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-500 focus:outline-none focus:border-cyan-500"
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
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">客户端</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">主题</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">发布者</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">QoS</th>
                <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">存储时间</th>
                <th className="px-4 py-3 text-center text-sm font-medium text-slate-400">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-700">
              {!loading && messages.map((msg) => (
                <tr
                  key={`${msg.clientId}#${msg.index}`}
                  onClick={() => handleMessageClick(msg)}
                  className="cursor-pointer transition-colors hover:bg-slate-700/50"
                >
                  <td className="px-4 py-3 text-sm text-slate-300">{msg.clientId}</td>
                  <td className="px-4 py-3 text-sm text-slate-300 font-mono break-all">{msg.topic ?? '-'}</td>
                  <td className="px-4 py-3 text-sm text-slate-400 font-mono break-all">{msg.publisherClientId ?? '-'}</td>
                  <td className="px-4 py-3">
                    <span className={`px-2 py-1 rounded text-xs font-medium ${
                      msg.qos === 2 ? 'bg-purple-500/20 text-purple-400' :
                      msg.qos === 1 ? 'bg-blue-500/20 text-blue-400' :
                      'bg-slate-500/20 text-slate-400'
                    }`}>
                      QoS {msg.qos}
                    </span>
                  </td>
                  <td className="px-4 py-3 text-sm text-slate-400 whitespace-nowrap">{formatTime(msg.timestamp)}</td>
                  <td className="px-4 py-3 text-center">
                    <div className="flex items-center justify-center gap-1">
                      <button
                        onClick={(e) => { e.stopPropagation(); handleDelete(msg); }}
                        disabled={isSuperuser !== true}
                        className="p-2 text-slate-400 hover:text-red-400 transition-colors disabled:opacity-30 disabled:cursor-not-allowed disabled:hover:text-slate-400"
                        title={isSuperuser !== true ? '仅超级用户可删除' : '删除该条离线消息'}
                      >
                        <Trash2 className="w-4 h-4" />
                      </button>
                      <button
                        onClick={(e) => { e.stopPropagation(); handleClearClient(msg.clientId); }}
                        disabled={isSuperuser !== true}
                        className="p-2 text-slate-400 hover:text-amber-400 transition-colors disabled:opacity-30 disabled:cursor-not-allowed disabled:hover:text-slate-400"
                        title={isSuperuser !== true ? '仅超级用户可清空' : `清空客户端 ${msg.clientId} 的全部离线消息`}
                      >
                        <Eraser className="w-4 h-4" />
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        {loading && <div className="text-center py-12 text-slate-500">加载中...</div>}
        {!loading && messages.length === 0 && (
          <div className="text-center py-12 text-slate-500">
            <Inbox className="w-12 h-12 mx-auto mb-3 opacity-50" />
            <p>{appliedClient || appliedTopic ? '暂无匹配的离线消息' : '暂无离线消息'}</p>
          </div>
        )}

        <div className="flex items-center justify-between px-4 py-3 border-t border-slate-700">
          <span className="text-slate-400 text-sm">共 {total} 条，第 {Math.max(1, page)}/{Math.max(1, totalPages)} 页</span>
          <div className="flex items-center gap-3">
            <select
              value={pageSize}
              onChange={(e) => changePageSize(Number(e.target.value))}
              disabled={loading}
              className="bg-slate-800 border border-slate-700 rounded-lg text-slate-300 text-sm px-2 py-1.5 focus:outline-none focus:border-cyan-500"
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
                    <User className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">客户端:</span>
                    <span className="text-white font-medium font-mono break-all">{selectedMessage.clientId}</span>
                  </div>
                  {selectedMessage.publisherClientId && (
                    <div className="flex items-center gap-3">
                      <Send className="w-4 h-4 text-slate-400" />
                      <span className="text-slate-400">发布者:</span>
                      <span className="text-white font-mono text-sm break-all">{selectedMessage.publisherClientId}</span>
                    </div>
                  )}
                  <div className="flex items-center gap-3">
                    <MessageSquare className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">主题:</span>
                    <span className="text-cyan-400 font-mono break-all">{selectedMessage.topic ?? '-'}</span>
                  </div>
                  <div className="flex items-center gap-3">
                    <Tag className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">QoS:</span>
                    <span className="text-white">{selectedMessage.qos}</span>
                  </div>
                  <div className="flex items-center gap-3">
                    <Clock className="w-4 h-4 text-slate-400" />
                    <span className="text-slate-400">存储时间:</span>
                    <span className="text-white">{formatTime(selectedMessage.timestamp)}</span>
                  </div>
                  {selectedMessage.expiryTime != null && (() => {
                    const remainSec = remainingSeconds(selectedMessage.expiryTime, now);
                    return (
                      <div className="flex items-center gap-3">
                        <AlertCircle className="w-4 h-4 text-amber-400" />
                        <span className="text-slate-400">过期时间:</span>
                        {remainSec > 0 ? (
                          <span className="text-amber-400 font-mono" title={`过期时间：${formatTime(selectedMessage.expiryTime)}`}>
                            还剩 {remainSec} 秒
                          </span>
                        ) : (
                          <span className="text-slate-400">{formatTime(selectedMessage.expiryTime)}</span>
                        )}
                      </div>
                    );
                  })()}
                  <div className="flex items-center gap-3">
                    <FileText className="w-4 h-4 text-slate-400" />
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
                  {selectedMessage.messageExpiryInterval != null && selectedMessage.messageExpiryInterval > 0 && (
                    <div className="flex items-center gap-3">
                      <Clock className="w-4 h-4 text-amber-400" />
                      <span className="text-slate-400">消息有效期:</span>
                      <span className="text-amber-400">{selectedMessage.messageExpiryInterval} 秒</span>
                    </div>
                  )}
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
                      {formatPayload(selectedMessage.payload)}
                    </pre>
                  </div>
                </div>
              </div>
            </motion.div>
          </>
        )}
      </AnimatePresence>

      {showDeleteConfirm && messageToDelete && (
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
            <p className="text-slate-300 mb-2">确定要删除这条离线消息吗？此操作不可恢复。</p>
            <p className="text-cyan-400 font-mono text-sm break-all mb-1">客户端：{messageToDelete.clientId}</p>
            <p className="text-cyan-400 font-mono text-sm break-all mb-6">主题：{messageToDelete.topic ?? '-'}</p>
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

      {showClearConfirm && (
        <div className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4">
          <motion.div
            initial={{ opacity: 0, scale: 0.95 }}
            animate={{ opacity: 1, scale: 1 }}
            className="bg-slate-800 rounded-xl border border-slate-700 w-full max-w-md p-6"
          >
            <div className="flex items-center gap-3 mb-4">
              <AlertCircle className="w-6 h-6 text-red-400" />
              <h3 className="text-lg font-semibold text-white">确认清空</h3>
            </div>
            <p className="text-slate-300 mb-6">
              确定要清空客户端 <span className="text-cyan-400 font-mono">{clientToClear}</span> 的所有离线消息吗？此操作不可恢复。
            </p>
            <div className="flex justify-end gap-3">
              <button
                onClick={() => { setShowClearConfirm(false); setClientToClear(null); }}
                disabled={deleting}
                className="px-4 py-2 text-slate-300 hover:text-white transition-colors disabled:opacity-50"
              >
                取消
              </button>
              <button
                onClick={confirmClearClient}
                disabled={deleting}
                className="px-4 py-2 bg-red-500 hover:bg-red-600 text-white rounded-lg transition-colors disabled:opacity-50"
              >
                {deleting ? '清空中...' : '清空'}
              </button>
            </div>
          </motion.div>
        </div>
      )}

      <PageSettingsDrawer
        open={showSettingsDrawer}
        title="离线消息设置"
        subtitle="与「MQTT 配置」中的离线消息相关配置等效，集群同步"
        fields={SETTINGS_FIELDS}
        readonly={isSuperuser !== true}
        onClose={() => setShowSettingsDrawer(false)}
      />
    </div>
  );
}
