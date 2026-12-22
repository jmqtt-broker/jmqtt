import React, { useState, useEffect, useCallback, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import {
  GitBranch,
  List,
  Search,
  ChevronRight,
  ChevronLeft,
  Users,
  Mail,
  X,
  Filter,
  Eye,
  Settings,
  Check,
  XCircle,
  User,
  RefreshCw,
  AlertCircle,
  Server,
  Hash,
  Tag,
  Copy,
  CheckCircle2
} from 'lucide-react';
import { mockApi } from '../services/mockApi';
import { getSubscriptions } from '../api';
import type { TopicNode, SubscriptionVO } from '../types/mqtt';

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

interface TreeNodeProps {
  node: TopicNode;
  level: number;
  searchTerm: string;
  onSelect: (node: TopicNode) => void;
}

const TreeNode: React.FC<TreeNodeProps> = ({ node, level, searchTerm, onSelect }) => {
  const [isExpanded, setIsExpanded] = useState(level < 2);
  const hasChildren = node.children && node.children.length > 0;
  const isMatch = searchTerm && node.name.toLowerCase().includes(searchTerm.toLowerCase());

  useEffect(() => {
    if (searchTerm) {
      setIsExpanded(true);
    }
  }, [searchTerm]);

  return (
    <div className="select-none">
      <motion.div
        className={`flex items-center py-2 px-3 rounded-lg cursor-pointer transition-colors ${
          isMatch ? 'bg-amber-500/20 border border-amber-500/50' : 'hover:bg-slate-800'
        }`}
        style={{ paddingLeft: `${level * 24 + 12}px` }}
        onClick={() => {
          if (hasChildren) {
            setIsExpanded(!isExpanded);
          }
          onSelect(node);
        }}
      >
        {hasChildren && (
          <motion.div
            animate={{ rotate: isExpanded ? 90 : 0 }}
            transition={{ duration: 0.2 }}
          >
            <ChevronRight className="w-4 h-4 text-slate-500 mr-2" />
          </motion.div>
        )}
        {!hasChildren && <span className="w-5 mr-2" />}
        {hasChildren ? (
          <GitBranch className="w-4 h-4 text-amber-500 mr-2" />
        ) : (
          <Mail className="w-4 h-4 text-slate-400 mr-2" />
        )}
        <span className="text-slate-200 text-sm flex-1">{node.name || 'root'}</span>
        <div className="flex items-center gap-4 text-xs text-slate-500">
          <span className="flex items-center gap-1">
            <Users className="w-3 h-3" />
            {node.subscriberCount}
          </span>
          <span className="flex items-center gap-1">
            <Mail className="w-3 h-3" />
            {node.messageCount.toLocaleString()}
          </span>
        </div>
      </motion.div>
      <AnimatePresence>
        {isExpanded && hasChildren && (
          <motion.div
            initial={{ opacity: 0, height: 0 }}
            animate={{ opacity: 1, height: 'auto' }}
            exit={{ opacity: 0, height: 0 }}
            transition={{ duration: 0.2 }}
          >
            {node.children.map((child, index) => (
              <TreeNode
                key={`${child.path}-${index}`}
                node={child}
                level={level + 1}
                searchTerm={searchTerm}
                onSelect={onSelect}
              />
            ))}
          </motion.div>
        )}
      </AnimatePresence>
    </div>
  );
};

const ViewToggle: React.FC<{
  view: 'tree' | 'list';
  onChange: (view: 'tree' | 'list') => void;
}> = ({ view, onChange }) => (
  <div className="flex items-center bg-slate-800 rounded-lg p-1">
    <button
      onClick={() => onChange('tree')}
      className={`flex items-center gap-2 px-3 py-1.5 rounded-md text-sm transition-colors ${
        view === 'tree'
          ? 'bg-amber-500 text-white'
          : 'text-slate-400 hover:text-white'
      }`}
    >
      <GitBranch className="w-4 h-4" />
      树形视图
    </button>
    <button
      onClick={() => onChange('list')}
      className={`flex items-center gap-2 px-3 py-1.5 rounded-md text-sm transition-colors ${
        view === 'list'
          ? 'bg-amber-500 text-white'
          : 'text-slate-400 hover:text-white'
      }`}
    >
      <List className="w-4 h-4" />
      列表视图
    </button>
  </div>
);

const SubscriptionDetailDrawer: React.FC<{
  subscription: SubscriptionVO;
  onClose: () => void;
}> = ({ subscription, onClose }) => {
  const qosLabels = ['最多一次', '至少一次', '恰好一次'];
  const [copiedField, setCopiedField] = useState<string | null>(null);
  const copy = (text: string, field: string) => {
    navigator.clipboard.writeText(text);
    setCopiedField(field);
    setTimeout(() => setCopiedField(null), 2000);
  };

  return (
    <>
      <motion.div
        initial={{ opacity: 0 }}
        animate={{ opacity: 1 }}
        exit={{ opacity: 0 }}
        onClick={onClose}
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
            <h3 className="text-lg font-semibold text-white flex items-center gap-2">
              <Eye className="w-5 h-5 text-amber-400" />
              订阅详情
            </h3>
            <button
              onClick={onClose}
              className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg transition-colors"
            >
              <X className="w-5 h-5" />
            </button>
          </div>
          <div className="space-y-4">
            <div className="bg-slate-900/50 rounded-lg p-3">
              <p className="text-slate-400 text-xs mb-1">订阅键</p>
              <div className="flex items-center gap-2">
                <p className="text-white font-medium font-mono text-sm break-all">{subscription.id}</p>
                <button
                  onClick={() => copy(subscription.id, 'id')}
                  className="text-slate-500 hover:text-blue-400 transition-colors shrink-0"
                >
                  {copiedField === 'id' ? <CheckCircle2 className="w-4 h-4 text-emerald-400" /> : <Copy className="w-4 h-4" />}
                </button>
              </div>
            </div>
            <div className="bg-slate-900/50 rounded-lg p-3">
              <p className="text-slate-400 text-xs mb-1">客户端ID</p>
              <p className="text-white font-medium font-mono break-all">{subscription.clientId}</p>
            </div>
            <div className="bg-slate-900/50 rounded-lg p-3">
              <p className="text-slate-400 text-xs mb-1">主题</p>
              <p className="text-amber-400 font-medium font-mono break-all">{subscription.topic}</p>
            </div>
            <div className="bg-slate-900/50 rounded-lg p-3">
              <p className="text-slate-400 text-xs mb-2">QoS 等级</p>
              <div className="flex items-center gap-2">
                <span className={`px-2 py-1 rounded text-xs font-medium ${
                  subscription.qos === 2 ? 'bg-purple-500/20 text-purple-400' :
                  subscription.qos === 1 ? 'bg-blue-500/20 text-blue-400' :
                  'bg-slate-500/20 text-slate-400'
                }`}>
                  QoS {subscription.qos}
                </span>
                <span className="text-slate-300 text-sm">{qosLabels[subscription.qos] ?? '-'}</span>
              </div>
            </div>
            <div className="bg-slate-900/50 rounded-lg p-3">
              <p className="text-slate-400 text-xs mb-1 flex items-center gap-1">
                <Server className="w-3 h-3" /> 所属节点
              </p>
              <p className="text-white font-mono text-sm break-all">{subscription.brokerId || '-'}</p>
            </div>
            <div className="bg-slate-900/50 rounded-lg p-3">
              <p className="text-slate-400 text-xs mb-2 flex items-center gap-2">
                <Settings className="w-3 h-3" />
                订阅选项 (MQTT 5.0)
              </p>
              <div className="space-y-2">
                <div className="flex items-center justify-between">
                  <span className="text-slate-300 text-sm">No Local</span>
                  {subscription.noLocal ? (
                    <span className="flex items-center gap-1 text-emerald-400 text-xs">
                      <Check className="w-3 h-3" /> 启用
                    </span>
                  ) : (
                    <span className="flex items-center gap-1 text-slate-500 text-xs">
                      <XCircle className="w-3 h-3" /> 禁用
                    </span>
                  )}
                </div>
                <div className="flex items-center justify-between">
                  <span className="text-slate-300 text-sm">Retain As Published</span>
                  {subscription.retainAsPublished ? (
                    <span className="flex items-center gap-1 text-emerald-400 text-xs">
                      <Check className="w-3 h-3" /> 启用
                    </span>
                  ) : (
                    <span className="flex items-center gap-1 text-slate-500 text-xs">
                      <XCircle className="w-3 h-3" /> 禁用
                    </span>
                  )}
                </div>
                <div className="flex items-center justify-between">
                  <span className="text-slate-300 text-sm">Retain Handling</span>
                  <span className="text-slate-300 text-xs">
                    {subscription.retainHandling === 0 ? '发送保留消息' :
                     subscription.retainHandling === 1 ? '如果未订阅则发送' :
                     subscription.retainHandling === 2 ? '不发送保留消息' : '-'}
                  </span>
                </div>
                {subscription.subscriptionIdentifier != null && (
                  <div className="flex items-center justify-between">
                    <span className="text-slate-300 text-sm">Subscription Identifier</span>
                    <span className="text-white font-mono text-xs">{subscription.subscriptionIdentifier}</span>
                  </div>
                )}
              </div>
            </div>
            {subscription.userProperties && Object.keys(subscription.userProperties).length > 0 && (
              <div className="bg-slate-900/50 rounded-lg p-3">
                <p className="text-slate-400 text-xs mb-2 flex items-center gap-1">
                  <Tag className="w-3 h-3" /> 用户属性 (MQTT 5.0)
                </p>
                <div className="space-y-1.5">
                  {Object.entries(subscription.userProperties).map(([key, value]) => (
                    <div key={key} className="flex items-center justify-between text-xs">
                      <span className="text-slate-400">{key}</span>
                      <span className="text-white font-mono break-all">{value}</span>
                    </div>
                  ))}
                </div>
              </div>
            )}
          </div>
        </div>
      </motion.div>
    </>
  );
};

const TopicTree: React.FC = () => {
  // 树形视图状态（保持不变）
  const [topicTree, setTopicTree] = useState<TopicNode | null>(null);
  const [treeLoading, setTreeLoading] = useState(true);
  const [searchTerm, setSearchTerm] = useState('');
  const [selectedNode, setSelectedNode] = useState<TopicNode | null>(null);

  // 列表视图状态（真实接口）
  const [subscriptions, setSubscriptions] = useState<SubscriptionVO[]>([]);
  const [listLoading, setListLoading] = useState(false);
  const [listError, setListError] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(DEFAULT_PAGE_SIZE);
  const [total, setTotal] = useState(0);
  const [totalPages, setTotalPages] = useState(0);
  const [clientFilter, setClientFilter] = useState('');
  const [appliedClient, setAppliedClient] = useState('');
  const [topicFilter, setTopicFilter] = useState('');
  const [appliedTopic, setAppliedTopic] = useState('');
  const [filterQoS, setFilterQoS] = useState<string>('all');
  const [selectedSubscription, setSelectedSubscription] = useState<SubscriptionVO | null>(null);

  const [view, setView] = useState<'tree' | 'list'>('list');

  useEffect(() => {
    mockApi.getTopicTree().then(tree => {
      setTopicTree(tree);
      setTreeLoading(false);
    });
  }, []);

  const loadSubscriptions = useCallback(async (
    p: number = page,
    ps: number = pageSize,
    clientId: string = appliedClient,
    topic: string = appliedTopic,
    qos: string = filterQoS
  ) => {
    try {
      setListLoading(true);
      setListError('');
      let res = await getSubscriptions({
        page: p,
        pageSize: ps,
        clientId: clientId || undefined,
        topic: topic || undefined,
        qos: qos === 'all' ? undefined : Number(qos)
      });
      // 订阅被客户端取消导致页码越界时自动回退
      if (res.list.length === 0 && res.total > 0 && p > 1) {
        res = await getSubscriptions({
          page: Math.max(1, res.totalPages),
          pageSize: ps,
          clientId: clientId || undefined,
          topic: topic || undefined,
          qos: qos === 'all' ? undefined : Number(qos)
        });
      }
      setSubscriptions(res.list);
      setTotal(res.total);
      setTotalPages(res.totalPages);
      setPage(res.page);
    } catch (e) {
      setListError(e instanceof Error ? e.message : '加载订阅列表失败');
    } finally {
      setListLoading(false);
    }
  }, [page, pageSize, appliedClient, appliedTopic, filterQoS]);

  useEffect(() => {
    if (view === 'list') {
      loadSubscriptions(1, DEFAULT_PAGE_SIZE, '', '', 'all');
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [view]);

  const flattenTopics = (node: TopicNode, path: string = ''): TopicNode[] => {
    const currentPath = path ? `${path}/${node.name}` : node.name;
    const result: TopicNode[] = [];
    if (node.name) {
      result.push({ ...node, path: currentPath });
    }
    if (node.children) {
      node.children.forEach(child => {
        result.push(...flattenTopics(child, currentPath || ''));
      });
    }
    return result;
  };

  const flatTopics = useMemo(() => {
    if (!topicTree) return [];
    return flattenTopics(topicTree);
  }, [topicTree]);

  const filteredTopics = useMemo(() => {
    let topics = flatTopics;
    if (searchTerm) {
      topics = topics.filter(t =>
        t.name.toLowerCase().includes(searchTerm.toLowerCase()) ||
        t.path.toLowerCase().includes(searchTerm.toLowerCase())
      );
    }
    return topics;
  }, [flatTopics, searchTerm]);

  const expandAll = () => {
    const buttons = document.querySelectorAll('[data-tree-toggle]');
    buttons.forEach(btn => (btn as HTMLElement).click());
  };

  const collapseAll = () => {
    setSearchTerm('');
  };

  const handleSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const clientId = clientFilter.trim();
    const topic = topicFilter.trim();
    setAppliedClient(clientId);
    setAppliedTopic(topic);
    loadSubscriptions(1, pageSize, clientId, topic, filterQoS);
  };

  const handleClientChange = (value: string) => {
    setClientFilter(value);
    if (value === '' && appliedClient !== '') {
      setAppliedClient('');
      loadSubscriptions(1, pageSize, '', appliedTopic, filterQoS);
    }
  };

  const handleTopicChange = (value: string) => {
    setTopicFilter(value);
    if (value === '' && appliedTopic !== '') {
      setAppliedTopic('');
      loadSubscriptions(1, pageSize, appliedClient, '', filterQoS);
    }
  };

  const changeQoS = (value: string) => {
    setFilterQoS(value);
    loadSubscriptions(1, pageSize, appliedClient, appliedTopic, value);
  };

  const goPage = (target: number) => {
    if (listLoading) return;
    const next = Math.min(Math.max(1, target), Math.max(1, totalPages));
    if (next === page) return;
    loadSubscriptions(next, pageSize, appliedClient, appliedTopic, filterQoS);
  };

  const changePageSize = (size: number) => {
    setPageSize(size);
    loadSubscriptions(1, size, appliedClient, appliedTopic, filterQoS);
  };

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-bold text-white flex items-center gap-3">
            <GitBranch className="w-7 h-7 text-amber-400" />
            订阅管理
          </h1>
          <p className="text-slate-400 mt-1">查看集群实时 MQTT 主题订阅</p>
        </div>
        <div className="flex items-center gap-2 text-sm text-slate-400">
          {view === 'tree' ? (
            <>
              <span>总主题数: {flatTopics.length}</span>
              <span className="mx-2">|</span>
              <span>总订阅数: {total}</span>
            </>
          ) : (
            <span>总订阅数: {total}</span>
          )}
          {view === 'list' && (
            <button
              onClick={() => loadSubscriptions(page, pageSize, appliedClient, appliedTopic, filterQoS)}
              disabled={listLoading}
              className="ml-2 flex items-center gap-1.5 px-3 py-1.5 bg-slate-800 hover:bg-slate-700 text-slate-300 rounded-lg text-sm transition-colors disabled:opacity-50"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${listLoading ? 'animate-spin' : ''}`} />
              刷新
            </button>
          )}
        </div>
      </div>

      {view === 'tree' ? (
        <>
          <div className="flex items-center gap-4">
            <div className="relative flex-1 max-w-md">
              <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-5 h-5 text-slate-500" />
              <input
                type="text"
                placeholder="搜索主题..."
                value={searchTerm}
                onChange={(e) => setSearchTerm(e.target.value)}
                className="w-full pl-10 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-slate-200 placeholder-slate-500 focus:outline-none focus:border-amber-500"
              />
            </div>
            <ViewToggle view={view} onChange={setView} />
            <button
              onClick={expandAll}
              className="px-4 py-2 bg-slate-800 hover:bg-slate-700 text-slate-300 rounded-lg text-sm transition-colors"
            >
              全部展开
            </button>
            <button
              onClick={collapseAll}
              className="px-4 py-2 bg-slate-800 hover:bg-slate-700 text-slate-300 rounded-lg text-sm transition-colors"
            >
              全部折叠
            </button>
          </div>

          <div className="bg-slate-900/50 border border-slate-800 rounded-xl overflow-hidden">
            <div className="flex items-center px-4 py-3 bg-slate-800/50 border-b border-slate-800 text-xs text-slate-400">
              <span className="flex-1">主题路径</span>
              <span className="w-24 text-center">订阅数</span>
              <span className="w-24 text-center">消息数</span>
            </div>
            <div className="p-2">
              {!treeLoading && topicTree && (
                <TreeNode
                  node={topicTree}
                  level={0}
                  searchTerm={searchTerm}
                  onSelect={setSelectedNode}
                />
              )}
            </div>
          </div>
        </>
      ) : (
        <>
          {listError && (
            <div className="flex items-center gap-2 px-4 py-3 bg-red-500/10 border border-red-500/30 rounded-lg text-red-300 text-sm">
              <AlertCircle className="w-4 h-4" />
              {listError}
              <button className="ml-auto hover:text-white" onClick={() => setListError('')}><X className="w-4 h-4" /></button>
            </div>
          )}

          <form onSubmit={handleSearch} className="flex flex-wrap items-center gap-3">
            <div className="relative flex-1 min-w-[200px] max-w-sm">
              <User className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400" />
              <input
                type="text"
                placeholder="搜索客户端ID，回车确认"
                value={clientFilter}
                onChange={(e) => handleClientChange(e.target.value)}
                className="w-full pl-9 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-500 focus:outline-none focus:border-amber-500"
              />
            </div>
            <div className="relative flex-1 min-w-[200px] max-w-sm">
              <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400" />
              <input
                type="text"
                placeholder="搜索 Topic，回车确认"
                value={topicFilter}
                onChange={(e) => handleTopicChange(e.target.value)}
                className="w-full pl-9 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white placeholder-slate-500 focus:outline-none focus:border-amber-500"
              />
            </div>
            <button
              type="submit"
              className="flex items-center gap-1 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg text-sm transition-colors"
            >
              <Search className="w-4 h-4" />
              搜索
            </button>
            <div className="relative">
              <Filter className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-slate-400" />
              <select
                value={filterQoS}
                onChange={(e) => changeQoS(e.target.value)}
                className="pl-9 pr-4 py-2 bg-slate-800 border border-slate-700 rounded-lg text-white text-sm focus:outline-none focus:border-amber-500 appearance-none cursor-pointer"
              >
                <option value="all">所有 QoS</option>
                <option value="0">QoS 0</option>
                <option value="1">QoS 1</option>
                <option value="2">QoS 2</option>
              </select>
            </div>
            <ViewToggle view={view} onChange={setView} />
          </form>

          <div className="bg-slate-800 rounded-xl border border-slate-700 overflow-hidden">
            <div className="overflow-x-auto">
              <table className="w-full">
                <thead className="bg-slate-900">
                  <tr>
                    <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">客户端ID</th>
                    <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">主题</th>
                    <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">QoS</th>
                    <th className="px-4 py-3 text-left text-sm font-medium text-slate-400">所属节点</th>
                    <th className="px-4 py-3 text-center text-sm font-medium text-slate-400">操作</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-700">
                  {!listLoading && subscriptions.map((sub) => (
                    <motion.tr
                      key={sub.id}
                      initial={{ opacity: 0 }}
                      animate={{ opacity: 1 }}
                      onClick={() => setSelectedSubscription(sub)}
                      className="cursor-pointer hover:bg-slate-700/50"
                    >
                      <td className="px-4 py-3 text-slate-300 text-sm font-mono break-all">{sub.clientId}</td>
                      <td className="px-4 py-3 text-amber-400 font-mono text-sm break-all">{sub.topic}</td>
                      <td className="px-4 py-3">
                        <span className={`px-2 py-1 rounded text-xs font-medium ${
                          sub.qos === 2 ? 'bg-purple-500/20 text-purple-400' :
                          sub.qos === 1 ? 'bg-blue-500/20 text-blue-400' :
                          'bg-slate-500/20 text-slate-400'
                        }`}>
                          QoS {sub.qos}
                        </span>
                      </td>
                      <td className="px-4 py-3 text-slate-400 text-sm font-mono break-all">{sub.brokerId || '-'}</td>
                      <td className="px-4 py-3 text-center">
                        <button
                          onClick={(e) => { e.stopPropagation(); setSelectedSubscription(sub); }}
                          className="text-amber-400 hover:text-amber-300 text-sm flex items-center gap-1 mx-auto"
                        >
                          <Eye className="w-4 h-4" />
                          详情
                        </button>
                      </td>
                    </motion.tr>
                  ))}
                </tbody>
              </table>
            </div>

            {listLoading && <div className="text-center py-12 text-slate-500">加载中...</div>}
            {!listLoading && subscriptions.length === 0 && (
              <div className="text-center py-12 text-slate-500">
                <List className="w-12 h-12 mx-auto mb-3 opacity-50" />
                <p>{appliedClient || appliedTopic || filterQoS !== 'all' ? '暂无匹配的订阅' : '暂无订阅'}</p>
              </div>
            )}

            <div className="flex items-center justify-between px-4 py-3 border-t border-slate-700">
              <span className="text-slate-400 text-sm">共 {total} 条，第 {Math.max(1, page)}/{Math.max(1, totalPages)} 页</span>
              <div className="flex items-center gap-3">
                <select
                  value={pageSize}
                  onChange={(e) => changePageSize(Number(e.target.value))}
                  disabled={listLoading}
                  className="bg-slate-800 border border-slate-700 rounded-lg text-slate-300 text-sm px-2 py-1.5 focus:outline-none focus:border-amber-500"
                >
                  {PAGE_SIZE_OPTIONS.map(size => <option key={size} value={size}>{size} 条/页</option>)}
                </select>
                <div className="flex items-center gap-1.5">
                  <button
                    onClick={() => goPage(page - 1)}
                    disabled={listLoading || page <= 1}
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
                        disabled={listLoading}
                        className={`min-w-[32px] h-8 px-2 text-sm rounded-lg transition-colors disabled:cursor-not-allowed ${
                          item === page ? 'bg-amber-500 text-white' : 'text-slate-300 hover:bg-slate-700'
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
                    disabled={listLoading || page >= Math.max(1, totalPages)}
                    className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
                    title="下一页"
                  >
                    <ChevronRight className="w-4 h-4" />
                  </button>
                </div>
              </div>
            </div>
          </div>
        </>
      )}

      <AnimatePresence>
        {selectedNode && (
          <motion.div
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4"
            onClick={() => setSelectedNode(null)}
          >
            <motion.div
              initial={{ scale: 0.95, opacity: 0 }}
              animate={{ scale: 1, opacity: 1 }}
              exit={{ scale: 0.95, opacity: 0 }}
              className="bg-slate-800 rounded-xl border border-slate-700 w-full max-w-lg"
              onClick={(e) => e.stopPropagation()}
            >
              <div className="flex items-center justify-between p-4 border-b border-slate-700">
                <h3 className="text-lg font-semibold text-white flex items-center gap-2">
                  <GitBranch className="w-5 h-5 text-amber-400" />
                  主题详情
                </h3>
                <button onClick={() => setSelectedNode(null)} className="text-slate-400 hover:text-white">
                  <X className="w-5 h-5" />
                </button>
              </div>
              <div className="p-4 space-y-4">
                <div className="bg-slate-900/50 rounded-lg p-3">
                  <p className="text-slate-400 text-xs mb-1">主题路径</p>
                  <p className="text-amber-400 font-medium font-mono">{selectedNode.path || '/'}</p>
                </div>
                <div className="grid grid-cols-2 gap-4">
                  <div className="bg-slate-900/50 rounded-lg p-3">
                    <p className="text-slate-400 text-xs mb-1 flex items-center gap-1">
                      <Users className="w-3 h-3" /> 订阅数
                    </p>
                    <p className="text-2xl font-bold text-white">{selectedNode.subscriberCount}</p>
                  </div>
                  <div className="bg-slate-900/50 rounded-lg p-3">
                    <p className="text-slate-400 text-xs mb-1 flex items-center gap-1">
                      <Mail className="w-3 h-3" /> 消息数
                    </p>
                    <p className="text-2xl font-bold text-white">{selectedNode.messageCount.toLocaleString()}</p>
                  </div>
                </div>
                {selectedNode.children && selectedNode.children.length > 0 && (
                  <div className="bg-slate-900/50 rounded-lg p-3">
                    <p className="text-slate-400 text-xs mb-2">子主题</p>
                    <div className="space-y-1">
                      {selectedNode.children.map((child, idx) => (
                        <div key={idx} className="flex items-center justify-between text-sm">
                          <span className="text-slate-300">{child.name}</span>
                          <span className="text-slate-500 text-xs">{child.subscriberCount} 订阅</span>
                        </div>
                      ))}
                    </div>
                  </div>
                )}
              </div>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>

      <AnimatePresence>
        {selectedSubscription && (
          <SubscriptionDetailDrawer
            subscription={selectedSubscription}
            onClose={() => setSelectedSubscription(null)}
          />
        )}
      </AnimatePresence>
    </div>
  );
};

export default TopicTree;
