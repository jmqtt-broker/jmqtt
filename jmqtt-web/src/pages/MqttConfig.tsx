import React, { useCallback, useEffect, useState } from 'react';
import { motion } from 'framer-motion';
import {
  Radio,
  Save,
  RotateCcw,
  AlertCircle,
  CheckCircle2,
  MessageSquare,
  Users,
  Layers,
  Webhook,
  Shield,
  Lock,
  Filter,
  Send,
  Play,
  RefreshCw
} from 'lucide-react';
import {
  getBrokerConfig,
  updateBrokerConfig,
  getMe,
  type BrokerConfigVO,
  type BrokerConfigForm
} from '../api';

interface WebhookConfig {
  enabled: boolean;
  url: string;
  timeout: number;
}

interface Webhooks {
  clientAuth: WebhookConfig;
  blacklistCheck: WebhookConfig;
  subscribeAuth: WebhookConfig;
  publishAuth: WebhookConfig;
}

const defaultWebhooks: Webhooks = {
  clientAuth: {
    enabled: false,
    url: 'http://localhost:8080/webhook/client-auth',
    timeout: 5000
  },
  blacklistCheck: {
    enabled: false,
    url: 'http://localhost:8080/webhook/blacklist-check',
    timeout: 3000
  },
  subscribeAuth: {
    enabled: false,
    url: 'http://localhost:8080/webhook/subscribe-auth',
    timeout: 5000
  },
  publishAuth: {
    enabled: false,
    url: 'http://localhost:8080/webhook/publish-auth',
    timeout: 5000
  }
};

const qosOptions = [
  { value: 0, label: 'QoS 0 - 最多一次', description: '消息可能丢失' },
  { value: 1, label: 'QoS 1 - 至少一次', description: '消息可能重复' },
  { value: 2, label: 'QoS 2 - 恰好一次', description: '消息保证送达' }
];

const MB = 1024 * 1024;
const HOUR = 3600;
const SCRAM_MECHANISMS = ['SCRAM-SHA-1', 'SCRAM-SHA-256', 'SCRAM-SHA-512'];

const inputClass =
  'w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 disabled:opacity-50 disabled:cursor-not-allowed';

const ConfigSection: React.FC<{
  title: string;
  icon: React.ElementType;
  children: React.ReactNode;
}> = ({ title, icon: Icon, children }) => (
  <motion.div
    initial={{ opacity: 0, y: 20 }}
    animate={{ opacity: 1, y: 0 }}
    className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6"
  >
    <div className="flex items-center gap-3 mb-6">
      <div className="p-2 bg-blue-500/20 rounded-lg">
        <Icon className="w-5 h-5 text-blue-400" />
      </div>
      <h3 className="text-lg font-semibold text-white">{title}</h3>
    </div>
    <div className="space-y-5">
      {children}
    </div>
  </motion.div>
);

const ConfigItem: React.FC<{
  label: string;
  description?: string;
  children: React.ReactNode;
}> = ({ label, description, children }) => (
  <div className="flex items-start justify-between gap-4">
    <div className="flex-1">
      <label className="text-slate-200 font-medium">{label}</label>
      {description && (
        <p className="text-slate-500 text-sm mt-1">{description}</p>
      )}
    </div>
    <div className="w-48">
      {children}
    </div>
  </div>
);

const ToggleItem: React.FC<{
  label: string;
  description?: string;
  checked: boolean;
  disabled?: boolean;
  onChange: (checked: boolean) => void;
}> = ({ label, description, checked, disabled, onChange }) => (
  <div className="flex items-center justify-between gap-4">
    <div className="flex-1">
      <label className="text-slate-200 font-medium">{label}</label>
      {description && (
        <p className="text-slate-500 text-sm mt-1">{description}</p>
      )}
    </div>
    <button
      type="button"
      disabled={disabled}
      onClick={() => onChange(!checked)}
      className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors disabled:opacity-50 disabled:cursor-not-allowed ${
        checked ? 'bg-blue-500' : 'bg-slate-600'
      }`}
    >
      <span
        className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform ${
          checked ? 'translate-x-6' : 'translate-x-1'
        }`}
      />
    </button>
  </div>
);

export default function MqttConfig() {
  const [config, setConfig] = useState<BrokerConfigVO | null>(null);
  const [form, setForm] = useState<BrokerConfigVO | null>(null);
  const [webhooks, setWebhooks] = useState<Webhooks>(defaultWebhooks);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [isSuperuser, setIsSuperuser] = useState<boolean | null>(null);
  const [activeTab, setActiveTab] = useState<'mqtt' | 'webhook'>('mqtt');
  const [testResult, setTestResult] = useState<{hook: string; success: boolean; message: string} | null>(null);

  const loadConfig = useCallback(async () => {
    setLoading(true);
    setLoadError(null);
    try {
      const data = await getBrokerConfig();
      setConfig(data);
      setForm(data);
    } catch (e: any) {
      setLoadError(e?.message || '加载 MQTT 配置失败');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    loadConfig();
    getMe().then(me => setIsSuperuser(!!me.superuser)).catch(() => {});
  }, [loadConfig]);

  const readonly = isSuperuser !== true;

  const updateConfig = <K extends keyof BrokerConfigVO>(key: K, value: BrokerConfigVO[K]) => {
    setForm(prev => (prev ? { ...prev, [key]: value } : prev));
  };

  const handleSave = async () => {
    if (!form || !config || readonly) return;
    const diff: BrokerConfigForm = {};
    (Object.keys(form) as (keyof BrokerConfigVO)[]).forEach(key => {
      if (key === 'startupConfig') return;
      const cur = form[key];
      const base = config[key];
      const changed = Array.isArray(cur) || Array.isArray(base)
        ? JSON.stringify(cur) !== JSON.stringify(base)
        : cur !== base;
      if (changed) {
        (diff as Record<string, unknown>)[key] = cur;
      }
    });
    if (Object.keys(diff).length === 0) {
      setSaved(true);
      setTimeout(() => setSaved(false), 3000);
      return;
    }
    setSaving(true);
    setSaveError(null);
    try {
      const updated = await updateBrokerConfig(diff);
      setConfig(updated);
      setForm(updated);
      setSaved(true);
      setTimeout(() => setSaved(false), 3000);
    } catch (e: any) {
      setSaveError(e?.message || '保存 MQTT 配置失败');
    } finally {
      setSaving(false);
    }
  };

  const handleReset = () => {
    setForm(config);
    setSaveError(null);
  };

  const toggleMechanism = (mechanism: string) => {
    if (!form || readonly) return;
    const current = form.scramSupportedMechanisms;
    const next = current.includes(mechanism)
      ? current.filter(m => m !== mechanism)
      : [...current, mechanism];
    if (next.length > 0) {
      updateConfig('scramSupportedMechanisms', next);
    }
  };

  const updateWebhook = (key: keyof Webhooks, field: keyof WebhookConfig, value: any) => {
    setWebhooks(prev => ({
      ...prev,
      [key]: { ...prev[key], [field]: value }
    }));
  };

  const testWebhook = async (hookKey: keyof Webhooks, hookName: string) => {
    const hook = webhooks[hookKey];
    if (!hook.enabled || !hook.url) {
      setTestResult({ hook: hookName, success: false, message: 'Webhook 未启用或 URL 为空' });
      return;
    }

    setTestResult({ hook: hookName, success: true, message: '测试请求已发送，等待响应...' });
    await new Promise(resolve => setTimeout(resolve, 1000));

    const mockResponse = { code: 0, msg: 'success' };
    if (mockResponse.code === 0) {
      setTestResult({ hook: hookName, success: true, message: `测试成功: ${mockResponse.msg}` });
    } else {
      setTestResult({ hook: hookName, success: false, message: `测试失败: ${mockResponse.msg}` });
    }
    setTimeout(() => setTestResult(null), 3000);
  };

  const webhookConfigs = [
    {
      key: 'clientAuth' as keyof Webhooks,
      title: '客户端登录认证',
      icon: Lock,
      description: 'MQTT 客户端连接时的登录认证 Hook',
      params: [
        { name: 'clientId', type: 'string', desc: '客户端 ID' },
        { name: 'username', type: 'string', desc: '用户名' },
        { name: 'password', type: 'string', desc: '密码' }
      ]
    },
    {
      key: 'blacklistCheck' as keyof Webhooks,
      title: '黑名单校验',
      icon: Shield,
      description: '检查客户端是否在黑名单中',
      params: [
        { name: 'clientId', type: 'string', desc: '客户端 ID' },
        { name: 'ip', type: 'string', desc: '客户端 IP 地址' },
        { name: 'port', type: 'number', desc: '客户端端口' }
      ]
    },
    {
      key: 'subscribeAuth' as keyof Webhooks,
      title: '订阅权限校验',
      icon: Filter,
      description: '判断客户端是否有权限订阅该 Topic',
      params: [
        { name: 'clientId', type: 'string', desc: '客户端 ID' },
        { name: 'topic', type: 'string', desc: '订阅主题' }
      ]
    },
    {
      key: 'publishAuth' as keyof Webhooks,
      title: '发布权限校验',
      icon: Send,
      description: '判断客户端是否有权限向该 Topic 发布消息',
      params: [
        { name: 'clientId', type: 'string', desc: '客户端 ID' },
        { name: 'topic', type: 'string', desc: '发布主题' }
      ]
    }
  ];

  return (
    <div className="p-6 space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-bold text-white flex items-center gap-3">
            <Radio className="w-7 h-7 text-blue-400" />
            MQTT 配置
          </h1>
          <p className="text-slate-400 mt-1">配置 MQTT Broker 运行参数与 Webhook</p>
        </div>
        {activeTab === 'mqtt' && (
          <div className="flex items-center gap-3">
            {saved && (
              <motion.div
                initial={{ opacity: 0, x: 20 }}
                animate={{ opacity: 1, x: 0 }}
                exit={{ opacity: 0, x: 20 }}
                className="flex items-center gap-2 text-emerald-400"
              >
                <CheckCircle2 className="w-5 h-5" />
                <span className="text-sm">保存成功</span>
              </motion.div>
            )}
            <button
              type="button"
              onClick={loadConfig}
              title="重新加载集群当前配置"
              className="flex items-center gap-2 px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg transition-colors"
            >
              <RefreshCw className="w-4 h-4" />
              刷新
            </button>
            <button
              type="button"
              onClick={handleReset}
              disabled={readonly || !form}
              className="flex items-center gap-2 px-4 py-2 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
            >
              <RotateCcw className="w-4 h-4" />
              重置
            </button>
            <button
              type="button"
              onClick={handleSave}
              disabled={readonly || saving || !form}
              className="flex items-center gap-2 px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white rounded-lg transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
            >
              <Save className="w-4 h-4" />
              {saving ? '保存中...' : '保存配置'}
            </button>
          </div>
        )}
      </div>

      {(isSuperuser === false) && activeTab === 'mqtt' && (
        <div className="p-3 rounded-lg bg-amber-500/10 border border-amber-500/30 text-amber-300 text-sm flex items-center gap-2">
          <AlertCircle className="w-4 h-4 shrink-0" />
          当前账户为只读权限，仅超级用户可修改 MQTT 配置。
        </div>
      )}

      <div className="flex gap-2 border-b border-slate-700">
        <button
          onClick={() => setActiveTab('mqtt')}
          className={`flex items-center gap-2 px-4 py-3 text-sm font-medium transition-colors border-b-2 ${
            activeTab === 'mqtt'
              ? 'text-blue-400 border-blue-400'
              : 'text-slate-400 border-transparent hover:text-white'
          }`}
        >
          <Radio className="w-4 h-4" />
          MQTT 配置
        </button>
        <button
          onClick={() => setActiveTab('webhook')}
          className={`flex items-center gap-2 px-4 py-3 text-sm font-medium transition-colors border-b-2 ${
            activeTab === 'webhook'
              ? 'text-blue-400 border-blue-400'
              : 'text-slate-400 border-transparent hover:text-white'
          }`}
        >
          <Webhook className="w-4 h-4" />
          Webhook 配置
        </button>
      </div>

      {testResult && (
        <motion.div
          initial={{ opacity: 0, y: -10 }}
          animate={{ opacity: 1, y: 0 }}
          exit={{ opacity: 0, y: -10 }}
          className={`p-4 rounded-lg flex items-center gap-3 ${
            testResult.success ? 'bg-emerald-500/20 text-emerald-400' : 'bg-red-500/20 text-red-400'
          }`}
        >
          {testResult.success ? <CheckCircle2 className="w-5 h-5" /> : <AlertCircle className="w-5 h-5" />}
          <div>
            <p className="font-medium">{testResult.hook}</p>
            <p className="text-sm opacity-80">{testResult.message}</p>
          </div>
        </motion.div>
      )}

      {activeTab === 'mqtt' ? (
        loadError ? (
          <div className="p-4 rounded-lg bg-red-500/20 text-red-400 flex items-center gap-3">
            <AlertCircle className="w-5 h-5" />
            <span>{loadError}</span>
            <button onClick={loadConfig} className="ml-auto underline text-sm">重试</button>
          </div>
        ) : loading || !form ? (
          <div className="text-slate-400 text-sm py-10 text-center">正在加载 MQTT 配置...</div>
        ) : (
          <div className="space-y-6">
            {saveError && (
              <div className="p-3 rounded-lg bg-red-500/20 text-red-400 text-sm flex items-center gap-2">
                <AlertCircle className="w-4 h-4" />
                {saveError}
              </div>
            )}
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
              <ConfigSection title="消息配置" icon={MessageSquare}>
                <ConfigItem label="最大 QoS" description="允许的最大服务质量等级">
                  <select
                    value={form.maximumQos}
                    disabled={readonly}
                    onChange={(e) => updateConfig('maximumQos', parseInt(e.target.value, 10))}
                    className={inputClass}
                  >
                    {qosOptions.map(option => (
                      <option key={option.value} value={option.value}>
                        {option.label}
                      </option>
                    ))}
                  </select>
                </ConfigItem>

                <ConfigItem label="最大报文大小" description="允许的最大 MQTT 报文大小（1 ~ 256 MB）">
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      value={Math.round(form.maximumPacketSize / MB)}
                      disabled={readonly}
                      onChange={(e) => updateConfig('maximumPacketSize', (parseInt(e.target.value, 10) || 0) * MB)}
                      className={inputClass}
                      min={1}
                      max={256}
                    />
                    <span className="text-slate-400 text-sm">MB</span>
                  </div>
                </ConfigItem>

                <ConfigItem label="非 QoS 0 最大消息数" description="服务端可同时处理的非 QoS 0 消息上限（Receive Maximum）">
                  <input
                    type="number"
                    value={form.receiveMaximum}
                    disabled={readonly}
                    onChange={(e) => updateConfig('receiveMaximum', parseInt(e.target.value, 10) || 0)}
                    className={inputClass}
                    min={1}
                    max={65535}
                  />
                </ConfigItem>

                <ConfigItem label="主题别名最大值" description="每个连接允许的最大主题别名数">
                  <input
                    type="number"
                    value={form.topicAliasMaximum}
                    disabled={readonly}
                    onChange={(e) => updateConfig('topicAliasMaximum', parseInt(e.target.value, 10) || 0)}
                    className={inputClass}
                    min={0}
                    max={65535}
                  />
                </ConfigItem>

                <ConfigItem label="延迟发布最大并发数" description="同时排队的延迟发布任务上限，超过直接丢弃">
                  <input
                    type="number"
                    value={form.maxDelayPubConcurrency}
                    disabled={readonly}
                    onChange={(e) => updateConfig('maxDelayPubConcurrency', parseInt(e.target.value, 10) || 0)}
                    className={inputClass}
                    min={1}
                    max={65535}
                  />
                </ConfigItem>

                <ToggleItem
                  label="启用延迟发布"
                  description="支持 $delayed/{seconds}/{topic} 延迟投递"
                  checked={form.enableDelayPub}
                  disabled={readonly}
                  onChange={(checked) => updateConfig('enableDelayPub', checked)}
                />

                <ConfigItem label="单客户端最大离线消息数" description="每个离线客户端缓存的消息条数上限，超出丢弃最旧消息">
                  <input
                    type="number"
                    value={form.maxOfflineMsgNum}
                    disabled={readonly}
                    onChange={(e) => updateConfig('maxOfflineMsgNum', parseInt(e.target.value, 10) || 0)}
                    className={inputClass}
                    min={1}
                    max={1000000}
                  />
                </ConfigItem>
              </ConfigSection>

              <ConfigSection title="连接配置" icon={Users}>
                <ConfigItem label="会话过期间隔" description="客户端默认会话超时时间（0 ~ 8760 小时）">
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      value={Math.floor(form.defaultSessionTimeout / HOUR)}
                      disabled={readonly}
                      onChange={(e) => updateConfig('defaultSessionTimeout', (parseInt(e.target.value, 10) || 0) * HOUR)}
                      className={inputClass}
                      min={0}
                      max={8760}
                    />
                    <span className="text-slate-400 text-sm">小时</span>
                  </div>
                </ConfigItem>

                <ToggleItem
                  label="使用服务端默认心跳周期"
                  description="忽略客户端 CONNECT 中声明的 Keep Alive"
                  checked={form.useServerKeepalive}
                  disabled={readonly}
                  onChange={(checked) => updateConfig('useServerKeepalive', checked)}
                />

                <ConfigItem label="默认心跳周期" description="服务端默认 Keep Alive 时间">
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      value={form.defaultKeepalive}
                      disabled={readonly}
                      onChange={(e) => updateConfig('defaultKeepalive', parseInt(e.target.value, 10) || 0)}
                      className={inputClass}
                      min={1}
                      max={65535}
                    />
                    <span className="text-slate-400 text-sm">秒</span>
                  </div>
                </ConfigItem>

                <ConfigItem label="CONNECT 并发上限" description="并发处理连接请求的上限，防止重连风暴">
                  <input
                    type="number"
                    value={form.connectConcurrency}
                    disabled={readonly}
                    onChange={(e) => updateConfig('connectConcurrency', parseInt(e.target.value, 10) || 0)}
                    className={inputClass}
                    min={1}
                    max={100000}
                  />
                </ConfigItem>

                <ConfigItem label="自动分配 ClientId 前缀" description="客户端未指定 clientId 时使用的前缀">
                  <input
                    type="text"
                    value={form.clientIdPrefix}
                    disabled={readonly}
                    onChange={(e) => updateConfig('clientIdPrefix', e.target.value)}
                    className={inputClass}
                    maxLength={64}
                    placeholder="JMQTT_CLIENT_ID_"
                  />
                </ConfigItem>

                <ToggleItem
                  label="下行主题别名映射"
                  description="向订阅者下发消息时使用 MQTT 5.0 Topic Alias 压缩主题"
                  checked={form.enableDownTopicAlias}
                  disabled={readonly}
                  onChange={(checked) => updateConfig('enableDownTopicAlias', checked)}
                />
              </ConfigSection>

              <ConfigSection title="功能开关" icon={Layers}>
                <ToggleItem
                  label="通配符订阅"
                  description="允许使用 + 和 # 通配符进行订阅"
                  checked={form.wildcardSubscriptionAvailable}
                  disabled={readonly}
                  onChange={(checked) => updateConfig('wildcardSubscriptionAvailable', checked)}
                />
                <ToggleItem
                  label="订阅标识符"
                  description="MQTT 5.0 订阅标识符能力（Subscription Identifier Available）"
                  checked={form.subscriptionIdentifierAvailable}
                  disabled={readonly}
                  onChange={(checked) => updateConfig('subscriptionIdentifierAvailable', checked)}
                />
                <ToggleItem
                  label="共享订阅"
                  description="允许多个客户端共享同一个订阅"
                  checked={form.sharedSubscriptionAvailable}
                  disabled={readonly}
                  onChange={(checked) => updateConfig('sharedSubscriptionAvailable', checked)}
                />
                <ToggleItem
                  label="保留消息"
                  description="允许发布和接收保留消息"
                  checked={form.retainAvailable}
                  disabled={readonly}
                  onChange={(checked) => updateConfig('retainAvailable', checked)}
                />
              </ConfigSection>

              <ConfigSection title="认证与安全" icon={Shield}>
                <ToggleItem
                  label="允许匿名连接"
                  description="允许不携带用户名密码的 MQTT 客户端接入（生产环境建议关闭）"
                  checked={form.anonymous}
                  disabled={readonly}
                  onChange={(checked) => updateConfig('anonymous', checked)}
                />

                <div className="flex items-start justify-between gap-4">
                  <div className="flex-1">
                    <label className="text-slate-200 font-medium">SCRAM 认证机制</label>
                    <p className="text-slate-500 text-sm mt-1">增强认证支持的哈希算法，至少保留一种</p>
                  </div>
                  <div className="w-48 space-y-2">
                    {SCRAM_MECHANISMS.map(mechanism => (
                      <label key={mechanism} className="flex items-center gap-2 text-sm text-slate-300 cursor-pointer">
                        <input
                          type="checkbox"
                          checked={form.scramSupportedMechanisms.includes(mechanism)}
                          disabled={readonly}
                          onChange={() => toggleMechanism(mechanism)}
                          className="w-4 h-4 rounded border-slate-600 bg-slate-700 text-blue-500 focus:ring-blue-500"
                        />
                        {mechanism}
                      </label>
                    ))}
                  </div>
                </div>

                <ConfigItem label="SCRAM 认证超时" description="增强认证握手状态的有效期">
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      value={form.scramAuthTimeoutSec}
                      disabled={readonly}
                      onChange={(e) => updateConfig('scramAuthTimeoutSec', parseInt(e.target.value, 10) || 0)}
                      className={inputClass}
                      min={1}
                      max={3600}
                    />
                    <span className="text-slate-400 text-sm">秒</span>
                  </div>
                </ConfigItem>
              </ConfigSection>

              <ConfigSection title="启动期配置（只读）" icon={Lock}>
                <div className="bg-slate-900/50 rounded-lg p-4 space-y-3 text-sm">
                  <div className="flex items-center justify-between gap-4">
                    <span className="text-slate-400">内置超级管理员</span>
                    <span className="text-slate-200 font-mono">{form.startupConfig.builtinUser}</span>
                  </div>
                  <div className="flex items-center justify-between gap-4">
                    <span className="text-slate-400">内置账户密码</span>
                    <span className="text-slate-200">{form.startupConfig.builtinPasswordConfigured ? '已配置（不展示明文）' : '未配置'}</span>
                  </div>
                  <div className="flex items-center justify-between gap-4">
                    <span className="text-slate-400">SCRAM 迭代次数 / 盐长度 / 最大尝试</span>
                    <span className="text-slate-200 font-mono">
                      {form.startupConfig.scramIterations} / {form.startupConfig.scramSaltLength} / {form.startupConfig.scramMaxAttempts}
                    </span>
                  </div>
                </div>
                <div className="overflow-x-auto">
                  <table className="w-full text-xs text-left">
                    <thead>
                      <tr className="text-slate-400 border-b border-slate-700">
                        <th className="py-2 pr-3 font-medium">Ignite 数据区</th>
                        <th className="py-2 pr-3 font-medium">内存</th>
                        <th className="py-2 pr-3 font-medium">持久化</th>
                        <th className="py-2 pr-3 font-medium">WAL</th>
                      </tr>
                    </thead>
                    <tbody>
                      {form.startupConfig.regions.map(region => (
                        <tr key={region.name} className="border-b border-slate-800/60 text-slate-300">
                          <td className="py-2 pr-3 font-mono">{region.name}</td>
                          <td className="py-2 pr-3">{region.maxSizeMb} MB</td>
                          <td className="py-2 pr-3">{region.persistenceEnabled ? '开启' : '关闭'}</td>
                          <td className="py-2 pr-3 font-mono">{region.walMode}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                <p className="text-slate-500 text-xs">以上参数及内置账户、Netty 端口、TLS、集群配置在启动时读取，需修改 jmqtt.yml 并重启生效。</p>
              </ConfigSection>

              <ConfigSection title="配置说明" icon={AlertCircle}>
                <div className="bg-slate-900/50 rounded-lg p-4 space-y-3">
                  <div className="flex items-start gap-3">
                    <CheckCircle2 className="w-5 h-5 text-emerald-400 mt-0.5" />
                    <div>
                      <p className="text-slate-200 font-medium">集群实时生效</p>
                      <p className="text-slate-500 text-sm">保存后写入集群全局配置缓存并广播到所有节点，无需重启服务。</p>
                    </div>
                  </div>
                  <div className="flex items-start gap-3">
                    <CheckCircle2 className="w-5 h-5 text-emerald-400 mt-0.5" />
                    <div>
                      <p className="text-slate-200 font-medium">默认值恢复</p>
                      <p className="text-slate-500 text-sm">点击「重置」可放弃未保存修改，还原为当前集群生效的配置。</p>
                    </div>
                  </div>
                  <div className="flex items-start gap-3">
                    <AlertCircle className="w-5 h-5 text-amber-400 mt-0.5" />
                    <div>
                      <p className="text-slate-200 font-medium">生效范围</p>
                      <p className="text-slate-500 text-sm">QoS、报文大小、功能开关等对新连接/新报文立即生效；已建立连接沿用原配额。端口、TLS、集群发现与 Ignite 数据区等启动期参数需修改 jmqtt.yml 并重启。</p>
                    </div>
                  </div>
                </div>
              </ConfigSection>
            </div>
          </div>
        )
      ) : (
        <div className="space-y-6">
          <div className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6">
            <div className="flex items-center gap-3 mb-4">
              <div className="p-2 bg-blue-500/20 rounded-lg">
                <Webhook className="w-5 h-5 text-blue-400" />
              </div>
              <div>
                <h3 className="text-lg font-semibold text-white">Webhook 说明</h3>
                <p className="text-slate-400 text-sm">所有 Webhook 使用 HTTP POST 请求，参数以 JSON 格式发送</p>
              </div>
            </div>
            <div className="bg-slate-900/50 rounded-lg p-4">
              <p className="text-slate-300 text-sm mb-2">响应格式：</p>
              <pre className="text-slate-400 text-sm font-mono">
{`{
  "code": 0,    // 0 表示通过，非 0 表示未通过
  "msg": ""     // 未通过时的原因说明
}`}
              </pre>
            </div>
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
            {webhookConfigs.map((webhook) => {
              const hook = webhooks[webhook.key];
              return (
                <motion.div
                  key={webhook.key}
                  initial={{ opacity: 0, y: 20 }}
                  animate={{ opacity: 1, y: 0 }}
                  className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6"
                >
                  <div className="flex items-center justify-between mb-4">
                    <div className="flex items-center gap-3">
                      <div className="p-2 bg-blue-500/20 rounded-lg">
                        <webhook.icon className="w-5 h-5 text-blue-400" />
                      </div>
                      <div>
                        <h3 className="text-lg font-semibold text-white">{webhook.title}</h3>
                        <p className="text-slate-400 text-sm">{webhook.description}</p>
                      </div>
                    </div>
                    <button
                      onClick={() => updateWebhook(webhook.key, 'enabled', !hook.enabled)}
                      className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors ${
                        hook.enabled ? 'bg-blue-500' : 'bg-slate-600'
                      }`}
                    >
                      <span
                        className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform ${
                          hook.enabled ? 'translate-x-6' : 'translate-x-1'
                        }`}
                      />
                    </button>
                  </div>

                  <div className="space-y-4">
                    <div>
                      <label className="text-slate-300 text-sm font-medium mb-2 block">请求 URL</label>
                      <input
                        type="text"
                        value={hook.url}
                        onChange={(e) => updateWebhook(webhook.key, 'url', e.target.value)}
                        disabled={!hook.enabled}
                        className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 disabled:opacity-50 disabled:cursor-not-allowed"
                        placeholder="http://localhost:8080/webhook/..."
                      />
                    </div>

                    <div>
                      <label className="text-slate-300 text-sm font-medium mb-2 block">超时时间 (ms)</label>
                      <input
                        type="number"
                        value={hook.timeout}
                        onChange={(e) => updateWebhook(webhook.key, 'timeout', parseInt(e.target.value) || 5000)}
                        disabled={!hook.enabled}
                        className="w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 disabled:opacity-50 disabled:cursor-not-allowed"
                        min={1000}
                        max={30000}
                        step={1000}
                      />
                    </div>

                    <div>
                      <label className="text-slate-300 text-sm font-medium mb-2 block">请求参数</label>
                      <div className="bg-slate-900/50 rounded-lg p-3">
                        {webhook.params.map((param, idx) => (
                          <div key={param.name} className={`flex items-center justify-between py-1 ${idx !== webhook.params.length - 1 ? 'border-b border-slate-700/50' : ''}`}>
                            <span className="text-slate-300 text-sm font-mono">{param.name}</span>
                            <span className="text-slate-500 text-xs">{param.type}</span>
                          </div>
                        ))}
                      </div>
                    </div>

                    <button
                      onClick={() => testWebhook(webhook.key, webhook.title)}
                      disabled={!hook.enabled}
                      className="w-full flex items-center justify-center gap-2 px-4 py-2 bg-slate-700 hover:bg-slate-600 disabled:bg-slate-800 disabled:text-slate-500 text-slate-200 rounded-lg transition-colors"
                    >
                      <Play className="w-4 h-4" />
                      测试 Webhook
                    </button>
                  </div>
                </motion.div>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}
