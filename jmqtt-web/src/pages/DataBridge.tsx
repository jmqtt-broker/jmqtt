import React, { useState, useEffect, useCallback, useRef } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import {
  Plus, Trash2, Edit3, Power, CheckCircle2, AlertCircle, Server, Database,
  MessageSquare, Link2, X, ChevronDown, ChevronRight, Activity, ArrowRight,
  Globe, Eye, EyeOff, RefreshCw, TestTube2, ArrowDownToLine, ArrowUpFromLine,
  Layers, Info
} from 'lucide-react';
import type {
  BridgeCapabilities, BridgeConfig, BridgeDirection, BridgeRule,
  BridgeRuleFormPayload, BridgeType, BridgeFormPayload
} from '../types/mqtt';
import {
  getMe, getBridgeCapabilities, getBridges, createBridge, updateBridge,
  setBridgeEnabled, deleteBridge, testBridge, createBridgeRule, updateBridgeRule,
  setBridgeRuleEnabled, deleteBridgeRule, previewBridgeTopic
} from '../api';

const TYPE_META: Record<BridgeType, { label: string; icon: React.ElementType; description: string }> = {
  mqtt: { label: 'MQTT', icon: MessageSquare, description: '对接外部 MQTT Broker' },
  kafka: { label: 'Kafka', icon: Server, description: 'Kafka 消息队列双向桥接' },
  rabbitmq: { label: 'RabbitMQ', icon: Server, description: 'AMQP 交换器与队列桥接' },
  rocketmq: { label: 'RocketMQ', icon: Server, description: 'RocketMQ 消息桥接' },
  mysql: { label: 'MySQL', icon: Database, description: 'Sink 写入 MySQL 数据表' },
  postgresql: { label: 'PostgreSQL', icon: Database, description: 'Sink 写入 PostgreSQL 数据表' },
  redis: { label: 'Redis', icon: Database, description: 'Sink 写入 Redis 缓存' },
  websocket: { label: 'WebSocket', icon: Globe, description: 'Broker 作为客户端连接远端 WS 服务' }
};

const TYPE_ORDER: BridgeType[] = [
  'kafka', 'rabbitmq', 'rocketmq', 'mqtt', 'websocket', 'postgresql', 'mysql', 'redis'
];

const DEFAULT_CONFIG: Record<BridgeType, Record<string, string>> = {
  kafka: { bootstrapServers: 'localhost:9092', acks: '1', retries: '3', lingerMs: '5', autoOffsetReset: 'latest' },
  rabbitmq: { host: 'localhost', port: '5672', virtualHost: '/', username: 'guest', password: '', exchange: 'jmqtt', exchangeType: 'topic', sourceQueue: '', useSSL: 'false' },
  rocketmq: { nameServer: 'localhost:9876', group: 'jmqtt-bridge' },
  mqtt: { host: 'localhost', port: '1883', username: '', password: '', clientId: '', ssl: 'false' },
  websocket: { url: 'ws://localhost:8080/mqtt', reconnect: 'true', reconnectInterval: '5000' },
  postgresql: { host: 'localhost', port: '5432', database: 'mqtt_data', username: 'postgres', password: '', sslmode: 'disable', maxPoolSize: '8' },
  mysql: { host: 'localhost', port: '3306', database: 'mqtt_data', username: 'root', password: '', useSSL: 'false', serverTimezone: 'Asia/Shanghai', maxPoolSize: '8' },
  redis: { host: 'localhost', port: '6379', password: '', database: '0' }
};

const isSqlBridge = (type: BridgeType) => type === 'postgresql' || type === 'mysql';
const targetLabel = (type: BridgeType) =>
  isSqlBridge(type) ? 'Table:' : type === 'rabbitmq' ? 'Key:' : 'Topic:';

const CONFIG_OPTION_LABELS: Record<string, string> = {
  latest: 'latest（仅消费新消息）',
  earliest: 'earliest（从最早位点消费）',
  none: 'none（无位点时报错）',
  false: 'false（不启用 SSL）',
  true: 'true（启用 SSL）',
  topic: 'topic（通配符绑定）',
  direct: 'direct（精确匹配）',
  fanout: 'fanout（广播）'
};

function normalizeBridgeConfig(type: BridgeType, config: Record<string, string>): Record<string, string> {
  const next = { ...config };
  if (type === 'kafka' && !['latest', 'earliest', 'none'].includes(next.autoOffsetReset || '')) {
    next.autoOffsetReset = 'latest';
  }
  if (type === 'mysql') {
    if (!['false', 'true'].includes(next.useSSL || '')) next.useSSL = 'false';
    if (!next.serverTimezone) next.serverTimezone = 'Asia/Shanghai';
    if (!next.maxPoolSize) next.maxPoolSize = '8';
  }
  if (type === 'rabbitmq') {
    if (!['topic', 'direct', 'fanout'].includes(next.exchangeType || '')) next.exchangeType = 'topic';
    if (!['false', 'true'].includes(next.useSSL || '')) next.useSSL = 'false';
    if (next.exchange === undefined) next.exchange = 'jmqtt';
    if (next.sourceQueue === undefined) next.sourceQueue = '';
  }
  return next;
}

const EMPTY_RULE_FORM: BridgeRuleFormPayload = {
  direction: 'SINK',
  enabled: true,
  topicFilter: '',
  targetTopic: '',
  sqlTemplate: '',
  targetTopicExpr: '',
  defaultTargetTopic: '',
  qos: 0,
  retain: false
};

interface DeleteConfirm {
  kind: 'bridge' | 'rule';
  id: string;
  bridgeId?: string;
  name: string;
}

function StatusBadge({ status }: { status: string }) {
  const map: Record<string, { cls: string; text: string }> = {
    RUNNING: { cls: 'bg-emerald-500/20 text-emerald-400', text: '已连接' },
    CONNECTED: { cls: 'bg-emerald-500/20 text-emerald-400', text: '已连接' },
    ERROR: { cls: 'bg-red-500/20 text-red-400', text: '错误' },
    DISABLED: { cls: 'bg-slate-600 text-slate-400', text: '已禁用' },
    STANDBY: { cls: 'bg-sky-500/20 text-sky-400', text: '待命' },
    NO_OWNER: { cls: 'bg-amber-500/20 text-amber-400', text: '等待节点' },
    UNSUPPORTED: { cls: 'bg-slate-600 text-slate-400', text: '待实现' },
    STOPPED: { cls: 'bg-slate-600 text-slate-400', text: '未连接' }
  };
  const info = map[status] || map.STOPPED;
  return (
    <span className={`inline-flex items-center gap-1.5 px-2 py-1 rounded text-xs ${info.cls}`}>
      {status === 'RUNNING' || status === 'CONNECTED'
        ? <CheckCircle2 className="w-3 h-3" />
        : status === 'ERROR' ? <AlertCircle className="w-3 h-3" /> : <Power className="w-3 h-3" />}
      {info.text}
    </span>
  );
}

export default function DataBridge() {
  const [bridges, setBridges] = useState<BridgeConfig[]>([]);
  const [capabilities, setCapabilities] = useState<BridgeCapabilities | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [notice, setNotice] = useState('');
  const [isSuperuser, setIsSuperuser] = useState(false);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [collapsedIds, setCollapsedIds] = useState<string[]>([]);
  const [testingId, setTestingId] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  const [showAddModal, setShowAddModal] = useState(false);
  const [editingBridge, setEditingBridge] = useState<BridgeConfig | null>(null);
  const [bridgeForm, setBridgeForm] = useState<BridgeFormPayload>({
    name: '', type: 'kafka', enabled: true, config: { ...DEFAULT_CONFIG.kafka }
  });
  const [showSecrets, setShowSecrets] = useState<Record<string, boolean>>({});

  const [ruleModalBridge, setRuleModalBridge] = useState<BridgeConfig | null>(null);
  const [editingRule, setEditingRule] = useState<BridgeRule | null>(null);
  const [ruleForm, setRuleForm] = useState<BridgeRuleFormPayload>({ ...EMPTY_RULE_FORM });
  const [previewPayload, setPreviewPayload] = useState('{"deviceId":"d001","tenantId":"t1"}');
  const [previewResult, setPreviewResult] = useState<string | null>(null);
  const [deleteConfirm, setDeleteConfirm] = useState<DeleteConfirm | null>(null);

  // 拖选弹窗内容时若鼠标移出弹窗再松开，浏览器会把 click 派发到 mousedown/mouseup 的共同祖先（遮罩），
  // 因此只在「按下与抬起都发生在遮罩本身、且位移很小、无文本选中」时才视为点击遮罩关闭。
  const backdropDownRef = useRef<{ x: number; y: number } | null>(null);
  const onBackdropMouseDown = (e: React.MouseEvent<HTMLDivElement>) => {
    backdropDownRef.current = e.target === e.currentTarget
      ? { x: e.clientX, y: e.clientY }
      : null;
  };
  const onBackdropClick = (e: React.MouseEvent<HTMLDivElement>, close: () => void) => {
    const start = backdropDownRef.current;
    backdropDownRef.current = null;
    if (e.target !== e.currentTarget || !start) return;
    if (window.getSelection()?.toString()) return;
    if (Math.hypot(e.clientX - start.x, e.clientY - start.y) > 5) return;
    close();
  };

  const fetchBridges = useCallback(async (silent = false) => {
    if (!silent) setLoading(true);
    try {
      const list = await getBridges();
      setBridges(list);
      setError('');
    } catch (e) {
      setError(e instanceof Error ? e.message : '加载桥接器失败');
    } finally {
      if (!silent) setLoading(false);
    }
  }, []);

  useEffect(() => {
    getMe().then(me => setIsSuperuser(!!me.superuser)).catch(() => setIsSuperuser(false));
    getBridgeCapabilities().then(setCapabilities).catch(() => setCapabilities(null));
    fetchBridges();
  }, [fetchBridges]);

  useEffect(() => {
    if (!autoRefresh) return;
    const timer = window.setInterval(() => fetchBridges(true), 10000);
    return () => window.clearInterval(timer);
  }, [autoRefresh, fetchBridges]);

  const flash = (msg: string) => {
    setNotice(msg);
    window.setTimeout(() => setNotice(''), 3500);
  };

  const toggleCollapse = (id: string) => {
    setCollapsedIds(prev => prev.includes(id) ? prev.filter(x => x !== id) : [...prev, id]);
  };

  const openAdd = () => {
    setEditingBridge(null);
    setBridgeForm({ name: '', type: 'kafka', enabled: true, config: normalizeBridgeConfig('kafka', DEFAULT_CONFIG.kafka) });
    setShowSecrets({});
    setShowAddModal(true);
  };

  const openEdit = (b: BridgeConfig) => {
    setEditingBridge(b);
    setBridgeForm({ name: b.name, type: b.type, enabled: b.enabled, config: normalizeBridgeConfig(b.type, b.config) });
    setShowSecrets({});
    setShowAddModal(true);
  };

  const selectType = (type: BridgeType) => {
    const cap = capabilities?.[type];
    if (!cap?.implemented) return;
    const existing = bridges.find(b => b.type === type);
    const base = existing?.config || DEFAULT_CONFIG[type] || {};
    setBridgeForm(prev => ({ ...prev, type, config: normalizeBridgeConfig(type, base) }));
  };

  const saveBridge = async () => {
    if (!bridgeForm.name.trim()) return;
    setSaving(true);
    setError('');
    try {
      const payload: BridgeFormPayload = {
        ...bridgeForm,
        name: bridgeForm.name.trim(),
        config: bridgeForm.config
      };
      if (editingBridge) {
        await updateBridge(editingBridge.id, payload);
        flash('桥接器已更新');
      } else {
        await createBridge(payload);
        flash('桥接器已创建');
      }
      setShowAddModal(false);
      await fetchBridges(true);
    } catch (e) {
      setError(e instanceof Error ? e.message : '保存桥接器失败');
    } finally {
      setSaving(false);
    }
  };

  const handleToggleBridge = async (b: BridgeConfig) => {
    try {
      await setBridgeEnabled(b.id, !b.enabled);
      await fetchBridges(true);
    } catch (e) {
      setError(e instanceof Error ? e.message : '切换状态失败');
    }
  };

  const handleTest = async (id: string) => {
    setTestingId(id);
    setError('');
    try {
      const res = await testBridge(id);
      flash(res.message);
    } catch (e) {
      setError(e instanceof Error ? e.message : '连接测试失败');
    } finally {
      setTestingId(null);
    }
  };

  const allowedDirections = (type: BridgeType): BridgeDirection[] =>
    capabilities?.[type]?.directions || (type === 'postgresql' || type === 'mysql' || type === 'redis'
      ? ['SINK'] : ['SINK', 'SOURCE']);

  const openAddRule = (b: BridgeConfig) => {
    const dirs = allowedDirections(b.type);
    setRuleModalBridge(b);
    setEditingRule(null);
    setRuleForm({ ...EMPTY_RULE_FORM, direction: dirs.includes('SINK') ? 'SINK' : dirs[0] });
    setPreviewResult(null);
  };

  const openEditRule = (b: BridgeConfig, r: BridgeRule) => {
    setRuleModalBridge(b);
    setEditingRule(r);
    setRuleForm({
      direction: r.direction || 'SINK',
      enabled: r.enabled,
      topicFilter: r.topicFilter || '',
      targetTopic: r.targetTopic || '',
      sqlTemplate: r.sqlTemplate || '',
      targetTopicExpr: r.targetTopicExpr || '',
      defaultTargetTopic: r.defaultTargetTopic || '',
      qos: r.qos ?? 0,
      retain: !!r.retain
    });
    setPreviewResult(null);
  };

  const saveRule = async () => {
    if (!ruleModalBridge || !ruleForm.topicFilter.trim()) return;
    setSaving(true);
    setError('');
    try {
      const payload: BridgeRuleFormPayload = {
        direction: ruleForm.direction,
        enabled: ruleForm.enabled,
        topicFilter: ruleForm.topicFilter.trim(),
        targetTopic: ruleForm.targetTopic?.trim() || undefined,
        sqlTemplate: ruleForm.sqlTemplate?.trim() || undefined,
        targetTopicExpr: ruleForm.targetTopicExpr?.trim() || undefined,
        defaultTargetTopic: ruleForm.defaultTargetTopic?.trim() || undefined,
        qos: ruleForm.qos,
        retain: ruleForm.retain
      };
      if (editingRule) {
        await updateBridgeRule(ruleModalBridge.id, editingRule.id, payload);
        flash('规则已更新');
      } else {
        await createBridgeRule(ruleModalBridge.id, payload);
        flash('规则已添加');
      }
      setRuleModalBridge(null);
      setCollapsedIds(prev => prev.filter(id => id !== ruleModalBridge.id));
      await fetchBridges(true);
    } catch (e) {
      setError(e instanceof Error ? e.message : '保存规则失败');
    } finally {
      setSaving(false);
    }
  };

  const handleToggleRule = async (bridgeId: string, r: BridgeRule) => {
    try {
      await setBridgeRuleEnabled(bridgeId, r.id, !r.enabled);
      await fetchBridges(true);
    } catch (e) {
      setError(e instanceof Error ? e.message : '切换规则失败');
    }
  };

  const confirmDelete = async () => {
    if (!deleteConfirm) return;
    setSaving(true);
    setError('');
    try {
      if (deleteConfirm.kind === 'bridge') {
        await deleteBridge(deleteConfirm.id);
        flash('桥接器已删除');
      } else if (deleteConfirm.bridgeId) {
        await deleteBridgeRule(deleteConfirm.bridgeId, deleteConfirm.id);
        flash('规则已删除');
      }
      setDeleteConfirm(null);
      await fetchBridges(true);
    } catch (e) {
      setError(e instanceof Error ? e.message : '删除失败');
    } finally {
      setSaving(false);
    }
  };

  const handlePreview = async () => {
    if (!ruleForm.targetTopicExpr) return;
    try {
      const res = await previewBridgeTopic({
        expr: ruleForm.targetTopicExpr,
        sourceTopic: ruleForm.topicFilter || 'devices/d001/telemetry',
        payload: previewPayload,
        qos: ruleForm.qos || 0
      });
      setPreviewResult(res.ok ? res.resolved : null);
    } catch (e) {
      setError(e instanceof Error ? e.message : '表达式解析失败');
    }
  };

  const cap = capabilities?.[bridgeForm.type];
  const configFields = cap?.configFields || [];
  const isSource = ruleForm.direction === 'SOURCE';
  const ruleDirections = ruleModalBridge ? allowedDirections(ruleModalBridge.type) : [];

  return (
    <div className="p-6">
      <div className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-white flex items-center gap-3">
            <Link2 className="w-7 h-7 text-blue-400" />
            数据桥接
          </h1>
          <p className="text-slate-400 mt-1">Sink 将集群消息转发至目标服务 · Source 将外部消息同步到 Broker 集群</p>
        </div>
        <div className="flex items-center gap-3">
          <label className="flex items-center gap-2 text-slate-400 text-sm cursor-pointer select-none">
            <input type="checkbox" checked={autoRefresh} onChange={e => setAutoRefresh(e.target.checked)}
              className="accent-blue-500 w-4 h-4" />
            自动刷新
          </label>
          <button onClick={() => fetchBridges()}
            className="flex items-center gap-2 px-3 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg transition-colors"
            title="刷新">
            <RefreshCw className="w-4 h-4" />
          </button>
          {isSuperuser && (
            <button onClick={openAdd}
              className="flex items-center gap-2 px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white rounded-lg transition-colors">
              <Plus className="w-4 h-4" />
              添加桥接器
            </button>
          )}
        </div>
      </div>

      {!isSuperuser && (
        <div className="mb-4 px-4 py-3 bg-slate-800/60 border border-slate-700 rounded-lg text-slate-400 text-sm flex items-center gap-2">
          <Info className="w-4 h-4" /> 当前账户不是超级用户，仅可查看桥接器与规则。
        </div>
      )}
      {error && (
        <div className="mb-4 px-4 py-3 bg-red-500/15 border border-red-500/30 rounded-lg text-red-300 text-sm flex items-center gap-2">
          <AlertCircle className="w-4 h-4" /> {error}
        </div>
      )}
      {notice && (
        <div className="mb-4 px-4 py-3 bg-emerald-500/15 border border-emerald-500/30 rounded-lg text-emerald-300 text-sm">
          {notice}
        </div>
      )}

      <div className="grid grid-cols-2 gap-4">
        {bridges.map((bridge) => {
          const meta = TYPE_META[bridge.type] || TYPE_META.kafka;
          const isExpanded = !collapsedIds.includes(bridge.id);
          const rules = bridge.rules || [];
          return (
            <motion.div key={bridge.id} initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }}
              className="bg-slate-800/50 border border-slate-700/50 rounded-xl overflow-hidden">
              <div className="p-6">
                <div className="flex items-start justify-between gap-3">
                  <div className="flex items-center gap-4 min-w-0">
                    <div className="p-3 bg-blue-500/20 rounded-lg shrink-0">
                      <meta.icon className="w-6 h-6 text-blue-400" />
                    </div>
                    <div className="min-w-0">
                      <div className="flex items-center gap-2 flex-wrap">
                        <h3 className="text-lg font-semibold text-white truncate">{bridge.name}</h3>
                        <span className="px-2 py-0.5 bg-slate-700 text-slate-300 rounded text-xs">{meta.label}</span>
                        {(['SINK', 'SOURCE'] as BridgeDirection[]).map(dir => {
                          const count = rules.filter(r => r.direction === dir).length;
                          if (count === 0) return null;
                          return (
                            <span key={dir} className={`inline-flex items-center gap-1 px-2 py-0.5 rounded text-xs ${
                              dir === 'SINK' ? 'bg-cyan-500/20 text-cyan-300' : 'bg-violet-500/20 text-violet-300'
                            }`}>
                              {dir === 'SINK'
                                ? <ArrowDownToLine className="w-3 h-3" /> : <ArrowUpFromLine className="w-3 h-3" />}
                              {dir} ×{count}
                            </span>
                          );
                        })}
                        <StatusBadge status={bridge.status} />
                      </div>
                      <p className="text-slate-400 text-sm mt-1">{meta.description}</p>
                      {bridge.ownerBrokerId && (
                        <p className="text-slate-500 text-xs mt-1">执行节点：<span className="font-mono">{bridge.ownerBrokerId}</span>（系统自动分配）</p>
                      )}
                    </div>
                  </div>
                  <div className="flex items-center gap-1 shrink-0">
                    <button onClick={() => handleToggleBridge(bridge)} disabled={!isSuperuser}
                      className={`p-2 rounded-lg transition-colors disabled:opacity-30 ${
                        bridge.enabled ? 'text-emerald-400 hover:bg-emerald-500/20' : 'text-slate-500 hover:bg-slate-700'
                      }`} title={bridge.enabled ? '禁用' : '启用'}>
                      <Power className="w-5 h-5" />
                    </button>
                    <button onClick={() => handleTest(bridge.id)} disabled={!isSuperuser || testingId === bridge.id}
                      className="p-2 text-sky-400 hover:bg-sky-500/20 rounded-lg transition-colors disabled:opacity-30"
                      title="测试连接">
                      <TestTube2 className="w-5 h-5" />
                    </button>
                    <button onClick={() => openEdit(bridge)} disabled={!isSuperuser}
                      className="p-2 text-blue-400 hover:bg-blue-500/20 rounded-lg transition-colors disabled:opacity-30"
                      title="编辑">
                      <Edit3 className="w-5 h-5" />
                    </button>
                    <button onClick={() => setDeleteConfirm({ kind: 'bridge', id: bridge.id, name: bridge.name })}
                      disabled={!isSuperuser}
                      className="p-2 text-red-400 hover:bg-red-500/20 rounded-lg transition-colors disabled:opacity-30"
                      title="删除">
                      <Trash2 className="w-5 h-5" />
                    </button>
                    <button onClick={() => toggleCollapse(bridge.id)}
                      className="p-2 text-slate-400 hover:bg-slate-700 rounded-lg transition-colors">
                      {isExpanded ? <ChevronDown className="w-5 h-5" /> : <ChevronRight className="w-5 h-5" />}
                    </button>
                  </div>
                </div>

                <div className="mt-4 grid grid-cols-4 gap-3">
                  <div className="bg-slate-900/50 rounded-lg p-3">
                    <p className="text-slate-400 text-xs">成功</p>
                    <p className="text-emerald-400 text-lg font-semibold">{bridge.success.toLocaleString()}</p>
                  </div>
                  <div className="bg-slate-900/50 rounded-lg p-3">
                    <p className="text-slate-400 text-xs">失败</p>
                    <p className="text-red-400 text-lg font-semibold">{bridge.failed.toLocaleString()}</p>
                  </div>
                  <div className="bg-slate-900/50 rounded-lg p-3">
                    <p className="text-slate-400 text-xs">重试 / 丢弃</p>
                    <p className="text-amber-400 text-lg font-semibold">
                      {bridge.retried.toLocaleString()} / {bridge.dropped.toLocaleString()}
                    </p>
                  </div>
                  <div className="bg-slate-900/50 rounded-lg p-3">
                    <p className="text-slate-400 text-xs">规则数量</p>
                    <p className="text-blue-400 text-lg font-semibold">{rules.length}</p>
                  </div>
                </div>

                {bridge.lastError && (
                  <p className="mt-3 text-xs text-red-300 bg-red-500/10 border border-red-500/20 rounded px-3 py-2 break-all">
                    最近错误：{bridge.lastError}
                  </p>
                )}

                <AnimatePresence>
                  {isExpanded && (
                    <motion.div initial={{ opacity: 0, height: 0 }} animate={{ opacity: 1, height: 'auto' }}
                      exit={{ opacity: 0, height: 0 }}
                      className="mt-4 pt-4 border-t border-slate-700/50">
                      <div className="flex items-center justify-between mb-3">
                        <h4 className="text-white font-medium flex items-center gap-2">
                          <Activity className="w-4 h-4 text-blue-400" />
                          桥接规则
                        </h4>
                        {isSuperuser && (
                          <button onClick={() => openAddRule(bridge)}
                            className="flex items-center gap-1 px-3 py-1.5 bg-blue-500/20 text-blue-400 hover:bg-blue-500/30 rounded text-sm transition-colors">
                            <Plus className="w-3 h-3" /> 添加规则
                          </button>
                        )}
                      </div>
                      {rules.length > 0 ? (
                        <div className="space-y-2">
                          {rules.map(r => (
                            <div key={r.id} className="flex items-center justify-between p-3 bg-slate-900/50 rounded-lg gap-2">
                              <div className="flex items-center gap-3 min-w-0">
                                <ArrowRight className="w-4 h-4 text-slate-500 shrink-0" />
                                <div className="min-w-0">
                                  <div className="flex items-center gap-2 flex-wrap">
                                    <span className={`inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[10px] font-sans ${
                                      r.direction === 'SINK'
                                        ? 'bg-cyan-500/20 text-cyan-300' : 'bg-violet-500/20 text-violet-300'
                                    }`}>
                                      {r.direction === 'SINK'
                                        ? <ArrowDownToLine className="w-3 h-3" /> : <ArrowUpFromLine className="w-3 h-3" />}
                                      {r.direction}
                                    </span>
                                    <span className="text-slate-300 font-mono text-sm">
                                      {r.topicFilter}
                                      <span className="text-blue-400 ml-2">
                                        {r.direction === 'SINK'
                                          ? `→ ${targetLabel(bridge.type)} ${r.targetTopic || '-'}`
                                          : `→ ${r.targetTopicExpr || r.defaultTargetTopic || '-'}`}
                                      </span>
                                    </span>
                                  </div>
                                  {r.direction === 'SOURCE' && (
                                    <p className="text-slate-500 text-xs mt-0.5">
                                      QoS {r.qos} · {r.retain ? 'Retain' : '普通'} · 回退：{r.defaultTargetTopic || '无'}
                                    </p>
                                  )}
                                  {isSqlBridge(bridge.type) && r.sqlTemplate && (
                                    <p className="text-slate-500 text-xs mt-0.5 truncate">自定义 SQL：{r.sqlTemplate}</p>
                                  )}
                                </div>
                                <span className={`px-2 py-0.5 rounded text-xs shrink-0 ${
                                  r.enabled ? 'bg-emerald-500/20 text-emerald-400' : 'bg-slate-600 text-slate-400'
                                }`}>{r.enabled ? '启用' : '禁用'}</span>
                              </div>
                              {isSuperuser && (
                                <div className="flex items-center gap-1 shrink-0">
                                  <button onClick={() => handleToggleRule(bridge.id, r)}
                                    className={`p-1.5 rounded transition-colors ${r.enabled ? 'text-emerald-400 hover:bg-emerald-500/20' : 'text-slate-500 hover:bg-slate-700'}`}>
                                    <Power className="w-4 h-4" />
                                  </button>
                                  <button onClick={() => openEditRule(bridge, r)}
                                    className="p-1.5 text-blue-400 hover:bg-blue-500/20 rounded transition-colors">
                                    <Edit3 className="w-4 h-4" />
                                  </button>
                                  <button onClick={() => setDeleteConfirm({
                                    kind: 'rule', id: r.id, bridgeId: bridge.id, name: r.topicFilter
                                  })} className="p-1.5 text-red-400 hover:bg-red-500/20 rounded transition-colors">
                                    <Trash2 className="w-4 h-4" />
                                  </button>
                                </div>
                              )}
                            </div>
                          ))}
                        </div>
                      ) : (
                        <p className="text-slate-500 text-sm">暂无规则</p>
                      )}
                    </motion.div>
                  )}
                </AnimatePresence>
              </div>
            </motion.div>
          );
        })}

        {!loading && bridges.length === 0 && (
          <div className="col-span-2 text-center py-12">
            <Layers className="w-12 h-12 mx-auto mb-3 text-slate-500" />
            <p className="text-slate-400">暂无桥接器</p>
            <p className="text-slate-500 text-sm mt-1">当前已实现 Kafka、RabbitMQ（Sink/Source）与 PostgreSQL、MySQL（Sink），点击上方按钮添加</p>
          </div>
        )}
      </div>

      {/* 添加 / 编辑桥接器 */}
      <AnimatePresence>
        {showAddModal && (
          <motion.div initial={{ opacity: 0 }} animate={{ opacity: 1 }} exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4"
            onMouseDown={onBackdropMouseDown}
            onClick={e => onBackdropClick(e, () => setShowAddModal(false))}>
            <motion.div initial={{ scale: 0.95, opacity: 0 }} animate={{ scale: 1, opacity: 1 }}
              exit={{ scale: 0.95, opacity: 0 }}
              className="bg-slate-800 rounded-xl border border-slate-700 max-w-2xl w-full max-h-[90vh] overflow-y-auto"
              onClick={e => e.stopPropagation()}>
              <div className="p-6 border-b border-slate-700 flex items-center justify-between">
                <h2 className="text-xl font-bold text-white">{editingBridge ? '编辑桥接器' : '添加桥接器'}</h2>
                <button onClick={() => setShowAddModal(false)} className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg">
                  <X className="w-5 h-5" />
                </button>
              </div>
              <div className="p-6 space-y-6">
                <div>
                  <label className="text-slate-200 font-medium mb-2 block">桥接器名称</label>
                  <input type="text" value={bridgeForm.name}
                    onChange={e => setBridgeForm(prev => ({ ...prev, name: e.target.value }))}
                    className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500"
                    placeholder="输入桥接器名称" />
                </div>

                <div>
                  <label className="text-slate-200 font-medium mb-2 block">桥接器类型</label>
                  <div className="grid grid-cols-4 gap-3">
                    {TYPE_ORDER.map(type => {
                      const meta = TYPE_META[type];
                      const implemented = capabilities?.[type]?.implemented ?? (type === 'kafka' || isSqlBridge(type));
                      const selected = bridgeForm.type === type;
                      const dirs = capabilities?.[type]?.directions || [];
                      return (
                        <button key={type} onClick={() => selectType(type)} disabled={!implemented}
                          className={`p-3 rounded-lg border transition-colors relative ${
                            selected ? 'border-blue-500 bg-blue-500/20'
                              : implemented ? 'border-slate-600 hover:border-slate-500' : 'border-slate-700 opacity-45 cursor-not-allowed'
                          }`}>
                          <meta.icon className={`w-5 h-5 mx-auto mb-1.5 ${selected ? 'text-blue-400' : 'text-slate-400'}`} />
                          <p className={`text-sm font-medium ${selected ? 'text-white' : 'text-slate-300'}`}>{meta.label}</p>
                          <p className="text-[10px] text-slate-500 mt-0.5">
                            {implemented ? dirs.join(' / ') : '待实现'}
                          </p>
                        </button>
                      );
                    })}
                  </div>
                </div>

                {configFields.length > 0 && (
                  <div>
                    <label className="text-slate-200 font-medium mb-2 block">连接配置</label>
                    <div className="grid grid-cols-2 gap-3">
                      {configFields.map(field => {
                        const isSecret = field.secret === 'true';
                        const hidden = isSecret && !showSecrets[field.key];
                        const options = field.options ? field.options.split(',').map(s => s.trim()).filter(Boolean) : [];
                        const currentValue = bridgeForm.config?.[field.key] ?? '';
                        return (
                          <div key={field.key}>
                            <label className="text-slate-400 text-sm mb-1 block">{field.label}</label>
                            {options.length > 0 ? (
                              <select
                                value={options.includes(currentValue) ? currentValue : options[0]}
                                onChange={e => setBridgeForm(prev => ({
                                  ...prev, config: { ...prev.config, [field.key]: e.target.value }
                                }))}
                                className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500">
                                {options.map(opt => (
                                  <option key={opt} value={opt}>{CONFIG_OPTION_LABELS[opt] || opt}</option>
                                ))}
                              </select>
                            ) : (
                              <div className="relative">
                                <input
                                  type={hidden ? 'password' : 'text'}
                                  value={currentValue}
                                  onChange={e => setBridgeForm(prev => ({
                                    ...prev, config: { ...prev.config, [field.key]: e.target.value }
                                  }))}
                                  className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 pr-10"
                                  placeholder={field.label}
                                />
                                {isSecret && (
                                  <button type="button"
                                    onClick={() => setShowSecrets(prev => ({ ...prev, [field.key]: !prev[field.key] }))}
                                    className="absolute right-2 top-1/2 -translate-y-1/2 p-1 text-slate-400 hover:text-white"
                                    title={hidden ? '显示' : '隐藏'}>
                                    {hidden ? <EyeOff className="w-4 h-4" /> : <Eye className="w-4 h-4" />}
                                  </button>
                                )}
                              </div>
                            )}
                          </div>
                        );
                      })}
                    </div>
                  </div>
                )}

                <div className="flex items-center gap-3">
                  <button type="button" onClick={() => setBridgeForm(prev => ({ ...prev, enabled: !prev.enabled }))}
                    className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors ${
                      bridgeForm.enabled ? 'bg-blue-500' : 'bg-slate-600'
                    }`}>
                    <span className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform ${
                      bridgeForm.enabled ? 'translate-x-6' : 'translate-x-1'
                    }`} />
                  </button>
                  <span className="text-slate-200">立即启用</span>
                </div>
              </div>
              <div className="p-6 border-t border-slate-700 flex gap-3">
                <button onClick={() => setShowAddModal(false)}
                  className="flex-1 px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg transition-colors">取消</button>
                <button onClick={saveBridge} disabled={saving || !bridgeForm.name.trim()}
                  className="flex-1 px-4 py-2 bg-blue-600 hover:bg-blue-700 disabled:bg-slate-700 disabled:text-slate-500 text-white rounded-lg transition-colors">
                  {saving ? '保存中...' : '保存'}
                </button>
              </div>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>

      {/* 添加 / 编辑规则 */}
      <AnimatePresence>
        {ruleModalBridge && (
          <motion.div initial={{ opacity: 0 }} animate={{ opacity: 1 }} exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4"
            onMouseDown={onBackdropMouseDown}
            onClick={e => onBackdropClick(e, () => setRuleModalBridge(null))}>
            <motion.div initial={{ scale: 0.95, opacity: 0 }} animate={{ scale: 1, opacity: 1 }}
              exit={{ scale: 0.95, opacity: 0 }}
              className="bg-slate-800 rounded-xl border border-slate-700 max-w-lg w-full max-h-[90vh] overflow-y-auto"
              onClick={e => e.stopPropagation()}>
              <div className="p-6 border-b border-slate-700 flex items-center justify-between">
                <h2 className="text-xl font-bold text-white">
                  {editingRule ? '编辑规则' : '添加规则'} · {ruleModalBridge.name}
                </h2>
                <button onClick={() => setRuleModalBridge(null)} className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg">
                  <X className="w-5 h-5" />
                </button>
              </div>
              <div className="p-6 space-y-4">
                <div>
                  <label className="text-slate-200 font-medium mb-2 block">规则方向</label>
                  <div className="flex gap-3">
                    {(['SINK', 'SOURCE'] as BridgeDirection[]).map(dir => {
                      const allowed = ruleDirections.includes(dir);
                      const selected = ruleForm.direction === dir;
                      return (
                        <button key={dir} type="button" disabled={!allowed}
                          onClick={() => setRuleForm(prev => ({ ...prev, direction: dir }))}
                          className={`flex-1 px-4 py-3 rounded-lg border text-left transition-colors ${
                            selected ? 'border-blue-500 bg-blue-500/20 text-white'
                              : allowed ? 'border-slate-600 text-slate-300 hover:border-slate-500'
                                : 'border-slate-700 text-slate-600 opacity-50 cursor-not-allowed'
                          }`}>
                          <div className="flex items-center gap-2 font-medium">
                            {dir === 'SINK' ? <ArrowDownToLine className="w-4 h-4" /> : <ArrowUpFromLine className="w-4 h-4" />}
                            {dir}
                          </div>
                          <p className="text-xs text-slate-400 mt-1">
                            {dir === 'SINK' ? '集群消息 → 目标服务' : '目标服务 → Broker 集群'}
                          </p>
                        </button>
                      );
                    })}
                  </div>
                  {!ruleDirections.includes('SOURCE') && (
                    <p className="text-slate-500 text-xs mt-1">当前桥接器类型仅支持 SINK 方向</p>
                  )}
                </div>

                <div>
                  <label className="text-slate-200 font-medium mb-2 block">
                    {isSource ? '来源 Topic / Queue（外部服务）' : 'MQTT Topic 过滤规则'}
                  </label>
                  <input type="text" value={ruleForm.topicFilter || ''}
                    onChange={e => setRuleForm(prev => ({ ...prev, topicFilter: e.target.value }))}
                    className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500"
                    placeholder={isSource ? '例如: device-events' : '例如: sensors/+/data'} />
                  {!isSource && <p className="text-slate-500 text-sm mt-1">支持通配符：+ 匹配单层级，# 匹配多层级</p>}
                </div>

                {!isSource && (
                  <>
                    <div>
                      <label className="text-slate-200 font-medium mb-2 block">
                        {isSqlBridge(ruleModalBridge.type) ? '目标数据表'
                          : ruleModalBridge.type === 'rabbitmq' ? '目标 Routing Key / 队列' : '目标 Kafka Topic'}
                      </label>
                      <input type="text" value={ruleForm.targetTopic || ''}
                        onChange={e => setRuleForm(prev => ({ ...prev, targetTopic: e.target.value }))}
                        className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500"
                        placeholder={isSqlBridge(ruleModalBridge.type) ? '例如: sensor_data'
                          : ruleModalBridge.type === 'rabbitmq' ? '例如: mqtt.sensors.data' : '例如: mqtt-sensors-data'} />
                    </div>
                    {isSqlBridge(ruleModalBridge.type) && (
                      <div>
                        <label className="text-slate-200 font-medium mb-2 block">自定义 SQL 模板（可选）</label>
                        <textarea rows={3} value={ruleForm.sqlTemplate || ''}
                          onChange={e => setRuleForm(prev => ({ ...prev, sqlTemplate: e.target.value }))}
                          className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 font-mono text-xs"
                          placeholder="默认 INSERT INTO 表名 (topic, client_id, qos, retain, payload, created_at) VALUES (?,?,?,?,?,?)" />
                        <p className="text-slate-500 text-xs mt-1">可用占位符：${'{topic}'} ${'{clientId}'} ${'{qos}'} ${'{retain}'} ${'{payload}'} ${'{timestamp}'}</p>
                      </div>
                    )}
                  </>
                )}

                {isSource && (
                  <>
                    <div>
                      <label className="text-slate-200 font-medium mb-2 block">目标 Topic 表达式</label>
                      <input type="text" value={ruleForm.targetTopicExpr || ''}
                        onChange={e => { setRuleForm(prev => ({ ...prev, targetTopicExpr: e.target.value })); setPreviewResult(null); }}
                        className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 font-mono text-sm"
                        placeholder="devices/${payload.deviceId}/telemetry" />
                      <p className="text-slate-500 text-xs mt-1">
                        支持 ${'{topic}'} ${'{clientId}'} ${'{qos}'} ${'{timestamp}'} ${'{payload.xxx}'}，以及 | default(&apos;x&apos;)、| date(&apos;yyyy/MM/dd&apos;)
                      </p>
                    </div>
                    <div>
                      <label className="text-slate-200 font-medium mb-2 block">默认回退 Topic</label>
                      <input type="text" value={ruleForm.defaultTargetTopic || ''}
                        onChange={e => setRuleForm(prev => ({ ...prev, defaultTargetTopic: e.target.value }))}
                        className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500"
                        placeholder="表达式解析失败时使用" />
                    </div>
                    <div className="grid grid-cols-2 gap-4">
                      <div>
                        <label className="text-slate-200 font-medium mb-2 block">注入 QoS</label>
                        <select value={ruleForm.qos ?? 0}
                          onChange={e => setRuleForm(prev => ({ ...prev, qos: Number(e.target.value) }))}
                          className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500">
                          <option value={0}>QoS 0</option>
                          <option value={1}>QoS 1</option>
                          <option value={2}>QoS 2</option>
                        </select>
                      </div>
                      <div className="flex items-end gap-3 pb-2">
                        <button type="button" onClick={() => setRuleForm(prev => ({ ...prev, retain: !prev.retain }))}
                          className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors ${
                            ruleForm.retain ? 'bg-blue-500' : 'bg-slate-600'
                          }`}>
                          <span className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform ${
                            ruleForm.retain ? 'translate-x-6' : 'translate-x-1'
                          }`} />
                        </button>
                        <span className="text-slate-200 text-sm">作为 Retain 消息</span>
                      </div>
                    </div>
                    <div className="bg-slate-900/50 rounded-lg p-3 space-y-2">
                      <p className="text-slate-400 text-xs">表达式结果预览</p>
                      <input type="text" value={previewPayload}
                        onChange={e => setPreviewPayload(e.target.value)}
                        className="w-full px-3 py-1.5 bg-slate-700 border border-slate-600 rounded text-white text-xs font-mono" />
                      <div className="flex items-center gap-2">
                        <button type="button" onClick={handlePreview}
                          className="px-3 py-1.5 bg-blue-500/20 text-blue-400 hover:bg-blue-500/30 rounded text-xs">
                          解析预览
                        </button>
                        {previewResult !== null && (
                          <span className={`text-xs font-mono ${previewResult ? 'text-emerald-400' : 'text-red-400'}`}>
                            {previewResult || '解析失败，将回退默认 Topic'}
                          </span>
                        )}
                      </div>
                    </div>
                  </>
                )}

                <div className="flex items-center gap-3">
                  <button type="button" onClick={() => setRuleForm(prev => ({ ...prev, enabled: !prev.enabled }))}
                    className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors ${
                      ruleForm.enabled ? 'bg-blue-500' : 'bg-slate-600'
                    }`}>
                    <span className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform ${
                      ruleForm.enabled ? 'translate-x-6' : 'translate-x-1'
                    }`} />
                  </button>
                  <span className="text-slate-200">立即启用</span>
                </div>
              </div>
              <div className="p-6 border-t border-slate-700 flex gap-3">
                <button onClick={() => setRuleModalBridge(null)}
                  className="flex-1 px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg">取消</button>
                <button onClick={saveRule} disabled={saving || !ruleForm.topicFilter?.trim()}
                  className="flex-1 px-4 py-2 bg-blue-600 hover:bg-blue-700 disabled:bg-slate-700 disabled:text-slate-500 text-white rounded-lg">
                  {saving ? '保存中...' : '保存'}
                </button>
              </div>
            </motion.div>
          </motion.div>
        )}
      </AnimatePresence>

      {/* 删除确认 */}
      <AnimatePresence>
        {deleteConfirm && (
          <motion.div initial={{ opacity: 0 }} animate={{ opacity: 1 }} exit={{ opacity: 0 }}
            className="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4">
            <motion.div initial={{ scale: 0.95 }} animate={{ scale: 1 }} exit={{ scale: 0.95 }}
              className="bg-slate-800 rounded-xl border border-slate-700 w-full max-w-md p-6">
              <div className="flex items-center gap-3 mb-4">
                <AlertCircle className="w-6 h-6 text-red-400" />
                <h3 className="text-lg font-semibold text-white">确认删除</h3>
              </div>
              <p className="text-slate-300 mb-6 break-all">
                确定要删除{deleteConfirm.kind === 'bridge' ? '桥接器' : '规则'}{' '}
                <span className="text-white font-mono">{deleteConfirm.name}</span> 吗？此操作不可恢复。
              </p>
              <div className="flex justify-end gap-3">
                <button onClick={() => setDeleteConfirm(null)}
                  className="px-4 py-2 text-slate-300 hover:text-white transition-colors">取消</button>
                <button onClick={confirmDelete} disabled={saving}
                  className="px-4 py-2 bg-red-500 hover:bg-red-600 text-white rounded-lg transition-colors">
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
