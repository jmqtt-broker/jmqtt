import React, { useCallback, useEffect, useRef, useState } from 'react';
import { motion } from 'framer-motion';
import {
  Radio,
  Save,
  AlertCircle,
  CheckCircle2,
  MessageSquare,
  Users,
  Layers,
  Webhook,
  Shield,
  Lock,
  Filter,
  RefreshCw,
  Network,
  Server,
  Waypoints,
  Globe,
  BarChart3
} from 'lucide-react';
import ExternalAuthSection, { toExternalAuthForm } from './ExternalAuthSection';
import {
  getBrokerConfig,
  updateBrokerConfig,
  getMe,
  type BrokerConfigVO,
  type BrokerConfigForm
} from '../api';

const qosOptions = [
  { value: 0, label: 'QoS 0 - 最多一次', description: '消息可能丢失' },
  { value: 1, label: 'QoS 1 - 至少一次', description: '消息可能重复' },
  { value: 2, label: 'QoS 2 - 恰好一次', description: '消息保证送达' }
];

const KB = 1024;
const MB = 1024 * 1024;
const HOUR = 3600;
const SCRAM_MECHANISMS = ['SCRAM-SHA-1', 'SCRAM-SHA-256', 'SCRAM-SHA-512'];

type EditableKey = Exclude<keyof BrokerConfigVO, 'startupConfig'>;
type SwitchKey =
  | 'enableDelayPub'
  | 'useServerKeepalive'
  | 'enableDownTopicAlias'
  | 'wildcardSubscriptionAvailable'
  | 'subscriptionIdentifierAvailable'
  | 'sharedSubscriptionAvailable'
  | 'retainAvailable'
  | 'anonymous'
  | 'aclDefaultAllow'
  | 'nettyNoDelay'
  | 'nettySoKeepAlive'
  | 'nettyPooledByteBufAllocatorEnable';

const SWITCH_LABELS: Record<SwitchKey, string> = {
  enableDelayPub: '启用延迟发布',
  useServerKeepalive: '使用服务端默认心跳周期',
  enableDownTopicAlias: '下行主题别名映射',
  wildcardSubscriptionAvailable: '通配符订阅',
  subscriptionIdentifierAvailable: '订阅标识符',
  sharedSubscriptionAvailable: '共享订阅',
  retainAvailable: '保留消息',
  anonymous: '允许匿名连接',
  aclDefaultAllow: 'ACL 默认允许',
  nettyNoDelay: 'TCP_NODELAY',
  nettySoKeepAlive: 'TCP 保活',
  nettyPooledByteBufAllocatorEnable: '池化 ByteBuf 分配器'
};

/** 各配置区域需点击「保存」的字段（switch 类型均即时提交，不在此列） */
const SECTION_FIELDS: Record<'message' | 'connection' | 'features' | 'subscription' | 'security' | 'netty', EditableKey[]> = {
  message: [
    'maximumQos', 'maximumPacketSize', 'receiveMaximum', 'topicAliasMaximum',
    'maxDelayPubConcurrency', 'maxOfflineMsgNum'
  ],
  connection: ['defaultSessionTimeout', 'defaultKeepalive', 'connectConcurrency', 'clientIdPrefix'],
  features: [],
  subscription: ['maxSubscriptionsPerClient', 'maxSubscriptionLevel'],
  security: ['scramSupportedMechanisms', 'scramAuthTimeoutSec'],
  netty: ['nettyTcpSndBuf', 'nettyTcpRcvBuf']
};

const inputClass =
  'w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 disabled:opacity-50 disabled:cursor-not-allowed';

const ConfigSection: React.FC<{
  title: string;
  icon: React.ElementType;
  onSave?: () => void;
  saving?: boolean;
  dirty?: boolean;
  readonly?: boolean;
  headerExtra?: React.ReactNode;
  children: React.ReactNode;
}> = ({ title, icon: Icon, onSave, saving, dirty, readonly, headerExtra, children }) => (
  <motion.div
    initial={{ opacity: 0, y: 20 }}
    animate={{ opacity: 1, y: 0 }}
    className="bg-slate-800/50 border border-slate-700/50 rounded-xl p-6"
  >
    <div className="flex items-center justify-between gap-3 mb-6">
      <div className="flex items-center gap-3">
        <div className="p-2 bg-blue-500/20 rounded-lg">
          <Icon className="w-5 h-5 text-blue-400" />
        </div>
        <h3 className="text-lg font-semibold text-white">{title}</h3>
      </div>
      <div className="flex items-center gap-3">
        {headerExtra}
        {onSave && (
          <button
            type="button"
            onClick={onSave}
            disabled={readonly || saving || !dirty}
            title={readonly ? '仅超级用户可修改' : '保存本区域修改并同步到全部节点'}
            className="flex items-center gap-1.5 px-3 py-1.5 text-sm bg-blue-600 hover:bg-blue-700 text-white rounded-lg transition-colors disabled:opacity-40 disabled:cursor-not-allowed"
          >
            <Save className="w-4 h-4" />
            {saving ? '保存中...' : '保存'}
          </button>
        )}
      </div>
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
  saving?: boolean;
  onChange: (checked: boolean) => void;
}> = ({ label, description, checked, disabled, saving, onChange }) => (
  <div className="flex items-center justify-between gap-4" title="开关切换后立即生效并同步到全部节点">
    <div className="flex-1">
      <label className="text-slate-200 font-medium inline-flex items-center gap-2">
        {label}
        {saving && <RefreshCw className="w-3.5 h-3.5 text-blue-400 animate-spin" />}
      </label>
      {description && (
        <p className="text-slate-500 text-sm mt-1">{description}</p>
      )}
    </div>
    <button
      type="button"
      disabled={disabled || saving}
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

const ReadonlyRows: React.FC<{ items: { label: string; value: React.ReactNode }[] }> = ({ items }) => (
  <div className="bg-slate-900/50 rounded-lg p-4 space-y-3 text-sm">
    {items.map(item => (
      <div key={item.label} className="flex items-start justify-between gap-4">
        <span className="text-slate-400 shrink-0">{item.label}</span>
        <span className="text-slate-200 font-mono text-right break-all">{item.value}</span>
      </div>
    ))}
  </div>
);

export default function MqttConfig() {
  const [config, setConfig] = useState<BrokerConfigVO | null>(null);
  const [form, setForm] = useState<BrokerConfigVO | null>(null);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);
  const [savingSection, setSavingSection] = useState<string | null>(null);
  const [savingSwitch, setSavingSwitch] = useState<Partial<Record<SwitchKey, boolean>>>({});
  const [switchingExternalAuth, setSwitchingExternalAuth] = useState<
    Partial<Record<'enabled' | 'cacheEnabled' | 'tlsInsecureSkipVerify', boolean>>
  >({});
  const [switchingMetrics, setSwitchingMetrics] = useState<
    Partial<Record<'enabled' | 'persist' | 'includeResendInDownlink', boolean>>
  >({});
  const [saveError, setSaveError] = useState<string | null>(null);
  const [isSuperuser, setIsSuperuser] = useState<boolean | null>(null);
  const [activeTab, setActiveTab] = useState<'mqtt' | 'webhook'>('mqtt');
  const savedTimer = useRef<number | undefined>(undefined);

  const flashSaved = useCallback(() => {
    setSaved(true);
    window.clearTimeout(savedTimer.current);
    savedTimer.current = window.setTimeout(() => setSaved(false), 3000);
  }, []);

  useEffect(() => () => window.clearTimeout(savedTimer.current), []);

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

  const buildDiff = (fields: EditableKey[], from: BrokerConfigVO, base: BrokerConfigVO): BrokerConfigForm => {
    const diff: BrokerConfigForm = {};
    for (const key of fields) {
      const cur = from[key];
      const prev = base[key];
      const changed = Array.isArray(cur) || Array.isArray(prev)
        ? JSON.stringify(cur) !== JSON.stringify(prev)
        : cur !== prev;
      if (changed) {
        (diff as Record<string, unknown>)[key] = cur;
      }
    }
    return diff;
  };

  const sectionDirty = (section: keyof typeof SECTION_FIELDS) =>
    !!form && !!config && Object.keys(buildDiff(SECTION_FIELDS[section], form, config)).length > 0;

  /** 只把本次提交的字段回写到本地真相源，避免覆盖其它区域尚未保存的编辑 */
  const applyServerConfig = (updated: BrokerConfigVO, keys: (keyof BrokerConfigVO)[]) => {
    setConfig(updated);
    setForm(prev => {
      if (!prev) return updated;
      const next = { ...prev };
      for (const key of keys) {
        (next as Record<string, unknown>)[key] = updated[key];
      }
      return next;
    });
  };

  const submitSection = async (section: keyof typeof SECTION_FIELDS) => {
    if (!form || !config || readonly || savingSection) return;
    const diff = buildDiff(SECTION_FIELDS[section], form, config);
    if (Object.keys(diff).length === 0) return;
    setSavingSection(section);
    setSaveError(null);
    try {
      const updated = await updateBrokerConfig(diff);
      applyServerConfig(updated, Object.keys(diff) as EditableKey[]);
      flashSaved();
    } catch (e: any) {
      setSaveError(e?.message || '保存 MQTT 配置失败');
    } finally {
      setSavingSection(null);
    }
  };

  /** switch 类型开关切换后立即提交并同步到集群全部节点 */
  const handleSwitchChange = async (key: SwitchKey, checked: boolean) => {
    if (!form || !config || readonly || savingSwitch[key]) return;
    const previous = config[key];
    updateConfig(key, checked);
    setSavingSwitch(prev => ({ ...prev, [key]: true }));
    setSaveError(null);
    try {
      const updated = await updateBrokerConfig({ [key]: checked } as BrokerConfigForm);
      applyServerConfig(updated, [key]);
      flashSaved();
    } catch (e: any) {
      setForm(prev => (prev ? { ...prev, [key]: previous } : prev));
      setSaveError(e?.message || `${SWITCH_LABELS[key]} 更新失败，已恢复原值`);
    } finally {
      setSavingSwitch(prev => ({ ...prev, [key]: false }));
    }
  };

  const externalAuthDirty = () =>
    !!form && !!config &&
    JSON.stringify(toExternalAuthForm(form.externalAuth)) !== JSON.stringify(toExternalAuthForm(config.externalAuth));

  const submitExternalAuth = async () => {
    if (!form || !config || readonly || savingSection) return;
    setSavingSection('externalAuth');
    setSaveError(null);
    try {
      const updated = await updateBrokerConfig({ externalAuth: toExternalAuthForm(form.externalAuth) });
      setConfig(updated);
      setForm(prev => prev ? { ...prev, externalAuth: updated.externalAuth } : updated);
      flashSaved();
    } catch (e: any) {
      setSaveError(e?.message || '保存外部 HTTP 认证配置失败');
    } finally {
      setSavingSection(null);
    }
  };

  type ExternalSwitchKey = 'enabled' | 'cacheEnabled' | 'tlsInsecureSkipVerify';
  const handleExternalAuthSwitch = async (key: ExternalSwitchKey, checked: boolean) => {
    if (!form || !config || readonly || switchingExternalAuth[key]) return;
    const previous = config.externalAuth[key];
    setForm(prev => prev ? { ...prev, externalAuth: { ...prev.externalAuth, [key]: checked } } : prev);
    setSwitchingExternalAuth(prev => ({ ...prev, [key]: true }));
    setSaveError(null);
    try {
      const updated = await updateBrokerConfig({ externalAuth: { [key]: checked } });
      setConfig(updated);
      setForm(prev => prev
        ? { ...prev, externalAuth: { ...prev.externalAuth, [key]: updated.externalAuth[key] } }
        : updated);
      flashSaved();
    } catch (e: any) {
      setForm(prev => prev ? { ...prev, externalAuth: { ...prev.externalAuth, [key]: previous } } : prev);
      setSaveError(e?.message || '开关更新失败，已恢复原值');
    } finally {
      setSwitchingExternalAuth(prev => ({ ...prev, [key]: false }));
    }
  };

  const metricsDirty = () =>
    !!form && !!config && JSON.stringify(form.metrics) !== JSON.stringify(config.metrics);

  const updateMetricsField = <K extends keyof NonNullable<BrokerConfigVO['metrics']>>(
    key: K, value: NonNullable<BrokerConfigVO['metrics']>[K]
  ) => {
    setForm(prev => prev
      ? { ...prev, metrics: { ...prev.metrics, [key]: value } }
      : prev);
  };

  const submitMetrics = async () => {
    if (!form || !config || readonly || savingSection || !form.metrics) return;
    setSavingSection('metrics');
    setSaveError(null);
    try {
      const updated = await updateBrokerConfig({ metrics: form.metrics });
      applyServerConfig(updated, ['metrics']);
      flashSaved();
    } catch (e: any) {
      setSaveError(e?.message || '保存消息统计配置失败');
    } finally {
      setSavingSection(null);
    }
  };

  type MetricsSwitchKey = 'enabled' | 'persist' | 'includeResendInDownlink';
  const handleMetricsSwitch = async (key: MetricsSwitchKey, checked: boolean) => {
    if (!form || !config || readonly || switchingMetrics[key]) return;
    const previous = config.metrics[key];
    updateMetricsField(key, checked);
    setSwitchingMetrics(prev => ({ ...prev, [key]: true }));
    setSaveError(null);
    try {
      const updated = await updateBrokerConfig({ metrics: { [key]: checked } });
      setConfig(updated);
      setForm(prev => prev
        ? { ...prev, metrics: { ...prev.metrics, [key]: updated.metrics[key] } }
        : updated);
      flashSaved();
    } catch (e: any) {
      updateMetricsField(key, previous);
      setSaveError(e?.message || '开关更新失败，已恢复原值');
    } finally {
      setSwitchingMetrics(prev => ({ ...prev, [key]: false }));
    }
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
        </div>
      </div>

      {isSuperuser === false && (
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

      {saveError && (
        <div className="p-3 rounded-lg bg-red-500/20 text-red-400 text-sm flex items-center gap-2">
          <AlertCircle className="w-4 h-4" />
          {saveError}
        </div>
      )}

      {loadError ? (
        <div className="p-4 rounded-lg bg-red-500/20 text-red-400 flex items-center gap-3">
          <AlertCircle className="w-5 h-5" />
          <span>{loadError}</span>
          <button onClick={loadConfig} className="ml-auto underline text-sm">重试</button>
        </div>
      ) : loading || !form || !config ? (
        <div className="text-slate-400 text-sm py-10 text-center">正在加载 MQTT 配置...</div>
      ) : activeTab === 'mqtt' ? (
        <div className="space-y-6">
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
              <ConfigSection
                title="消息配置"
                icon={MessageSquare}
                onSave={() => submitSection('message')}
                saving={savingSection === 'message'}
                dirty={sectionDirty('message')}
                readonly={readonly}
              >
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
                  saving={!!savingSwitch.enableDelayPub}
                  onChange={(checked) => handleSwitchChange('enableDelayPub', checked)}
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

              <ConfigSection
                title="连接配置"
                icon={Users}
                onSave={() => submitSection('connection')}
                saving={savingSection === 'connection'}
                dirty={sectionDirty('connection')}
                readonly={readonly}
              >
                <ConfigItem label="会话过期间隔" description="客户端默认会话超时时间（0 ~ 8760 小时），非5.0协议，client无会话过期时间，由broker默认控制">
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
                  saving={!!savingSwitch.useServerKeepalive}
                  onChange={(checked) => handleSwitchChange('useServerKeepalive', checked)}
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
                  saving={!!savingSwitch.enableDownTopicAlias}
                  onChange={(checked) => handleSwitchChange('enableDownTopicAlias', checked)}
                />
              </ConfigSection>

              <ConfigSection
                title="功能开关"
                icon={Layers}
                headerExtra={<span className="text-xs text-slate-400">开关即时生效</span>}
              >
                <ToggleItem
                  label="通配符订阅"
                  description="允许使用 + 和 # 通配符进行订阅"
                  checked={form.wildcardSubscriptionAvailable}
                  disabled={readonly}
                  saving={!!savingSwitch.wildcardSubscriptionAvailable}
                  onChange={(checked) => handleSwitchChange('wildcardSubscriptionAvailable', checked)}
                />
                <ToggleItem
                  label="订阅标识符"
                  description="MQTT 5.0 订阅标识符能力（Subscription Identifier Available）"
                  checked={form.subscriptionIdentifierAvailable}
                  disabled={readonly}
                  saving={!!savingSwitch.subscriptionIdentifierAvailable}
                  onChange={(checked) => handleSwitchChange('subscriptionIdentifierAvailable', checked)}
                />
                <ToggleItem
                  label="共享订阅"
                  description="允许多个客户端共享同一个订阅"
                  checked={form.sharedSubscriptionAvailable}
                  disabled={readonly}
                  saving={!!savingSwitch.sharedSubscriptionAvailable}
                  onChange={(checked) => handleSwitchChange('sharedSubscriptionAvailable', checked)}
                />
                <ToggleItem
                  label="保留消息"
                  description="允许发布和接收保留消息"
                  checked={form.retainAvailable}
                  disabled={readonly}
                  saving={!!savingSwitch.retainAvailable}
                  onChange={(checked) => handleSwitchChange('retainAvailable', checked)}
                />
                <ToggleItem
                  label="ACL 默认允许"
                  description="未命中任何 ACL 规则时是否放行；正式启用 ACL 后建议关闭"
                  checked={form.aclDefaultAllow}
                  disabled={readonly}
                  saving={!!savingSwitch.aclDefaultAllow}
                  onChange={(checked) => handleSwitchChange('aclDefaultAllow', checked)}
                />
              </ConfigSection>

              <ConfigSection
                title="订阅配置"
                icon={Filter}
                onSave={() => submitSection('subscription')}
                saving={savingSection === 'subscription'}
                dirty={sectionDirty('subscription')}
                readonly={readonly}
              >
                <ConfigItem
                  label="单客户端最大订阅数"
                  description="每个客户端允许同时保持的订阅主题上限（1 ~ 10000），重复订阅同一主题不重复计数"
                >
                  <input
                    type="number"
                    value={form.maxSubscriptionsPerClient}
                    disabled={readonly}
                    onChange={(e) => updateConfig('maxSubscriptionsPerClient', parseInt(e.target.value, 10) || 0)}
                    className={inputClass}
                    min={1}
                    max={10000}
                  />
                </ConfigItem>

                <ConfigItem
                  label="最大订阅层级"
                  description="订阅主题按 / 分隔的最大层级数（1 ~ 128），共享订阅不计 $share/{group} 前缀"
                >
                  <input
                    type="number"
                    value={form.maxSubscriptionLevel}
                    disabled={readonly}
                    onChange={(e) => updateConfig('maxSubscriptionLevel', parseInt(e.target.value, 10) || 0)}
                    className={inputClass}
                    min={1}
                    max={128}
                  />
                </ConfigItem>

                <p className="text-slate-500 text-xs">
                  保存后同步到全部节点，对新 SUBSCRIBE 立即生效；超限条目在 SUBACK 中返回失败原因码，不影响已有订阅与连接。
                </p>
              </ConfigSection>

              <ConfigSection
                title="认证与安全"
                icon={Shield}
                onSave={() => submitSection('security')}
                saving={savingSection === 'security'}
                dirty={sectionDirty('security')}
                readonly={readonly}
              >
                <ToggleItem
                  label="允许匿名连接"
                  description="允许不携带用户名密码的 MQTT 客户端接入（生产环境建议关闭）"
                  checked={form.anonymous}
                  disabled={readonly}
                  saving={!!savingSwitch.anonymous}
                  onChange={(checked) => handleSwitchChange('anonymous', checked)}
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

                <div className="pt-2 border-t border-slate-700/60 space-y-3">
                  <ReadonlyRows
                    items={[
                      { label: 'SCRAM 迭代次数', value: form.scramIterations },
                      { label: 'SCRAM 盐长度', value: `${form.scramSaltLength} 字节` },
                      { label: 'SCRAM 最大尝试次数', value: form.scramMaxAttempts }
                    ]}
                  />
                </div>
              </ConfigSection>

              <ConfigSection
                title="Netty 连接参数"
                icon={Network}
                onSave={() => submitSection('netty')}
                saving={savingSection === 'netty'}
                dirty={sectionDirty('netty')}
                readonly={readonly}
                headerExtra={<span className="text-xs text-slate-400">新连接生效</span>}
              >
                <ToggleItem
                  label="TCP_NODELAY"
                  description="新连接禁用 Nagle 算法，降低小报文延迟"
                  checked={form.nettyNoDelay}
                  disabled={readonly}
                  saving={!!savingSwitch.nettyNoDelay}
                  onChange={(checked) => handleSwitchChange('nettyNoDelay', checked)}
                />
                <ToggleItem
                  label="TCP 保活"
                  description="新连接开启 SO_KEEPALIVE，探测半开连接"
                  checked={form.nettySoKeepAlive}
                  disabled={readonly}
                  saving={!!savingSwitch.nettySoKeepAlive}
                  onChange={(checked) => handleSwitchChange('nettySoKeepAlive', checked)}
                />
                <ToggleItem
                  label="池化 ByteBuf 分配器"
                  description="新连接使用 PooledByteBufAllocator，减少内存分配与 GC 压力"
                  checked={form.nettyPooledByteBufAllocatorEnable}
                  disabled={readonly}
                  saving={!!savingSwitch.nettyPooledByteBufAllocatorEnable}
                  onChange={(checked) => handleSwitchChange('nettyPooledByteBufAllocatorEnable', checked)}
                />

                <ConfigItem label="TCP 发送缓冲" description="新连接的 SO_SNDBUF（1 ~ 16384 KB）">
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      value={Math.round(form.nettyTcpSndBuf / KB)}
                      disabled={readonly}
                      onChange={(e) => updateConfig('nettyTcpSndBuf', (parseInt(e.target.value, 10) || 0) * KB)}
                      className={inputClass}
                      min={1}
                      max={16384}
                    />
                    <span className="text-slate-400 text-sm">KB</span>
                  </div>
                </ConfigItem>

                <ConfigItem label="TCP 接收缓冲" description="新连接的 SO_RCVBUF（1 ~ 16384 KB）">
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      value={Math.round(form.nettyTcpRcvBuf / KB)}
                      disabled={readonly}
                      onChange={(e) => updateConfig('nettyTcpRcvBuf', (parseInt(e.target.value, 10) || 0) * KB)}
                      className={inputClass}
                      min={1}
                      max={16384}
                    />
                    <span className="text-slate-400 text-sm">KB</span>
                  </div>
                </ConfigItem>
              </ConfigSection>

              <ConfigSection title="Netty 端口与启动期参数（只读）" icon={Server}>
                <div className="overflow-x-auto">
                  <table className="w-full text-xs text-left">
                    <thead>
                      <tr className="text-slate-400 border-b border-slate-700">
                        <th className="py-2 pr-3 font-medium">传输方式</th>
                        <th className="py-2 pr-3 font-medium">状态</th>
                        <th className="py-2 pr-3 font-medium">端口</th>
                      </tr>
                    </thead>
                    <tbody>
                      {[
                        { name: 'TCP', enabled: form.nettyStartupConfig.enableTcp, port: form.nettyStartupConfig.tcpPort },
                        { name: 'WebSocket', enabled: form.nettyStartupConfig.enableWebsocket, port: form.nettyStartupConfig.websocketPort },
                        { name: 'SSL / TCP', enabled: form.nettyStartupConfig.enableSslTcp, port: form.nettyStartupConfig.sslTcpPort },
                        { name: 'SSL / WebSocket', enabled: form.nettyStartupConfig.enableSslWebsocket, port: form.nettyStartupConfig.sslWebsocketPort },
                        { name: 'QUIC', enabled: form.nettyStartupConfig.enableQuic, port: form.nettyStartupConfig.quicPort }
                      ].map(item => (
                        <tr key={item.name} className="border-b border-slate-800/60 text-slate-300">
                          <td className="py-2 pr-3 font-mono">{item.name}</td>
                          <td className="py-2 pr-3">
                            <span className={item.enabled ? 'text-emerald-400' : 'text-slate-500'}>
                              {item.enabled ? '开启' : '关闭'}
                            </span>
                          </td>
                          <td className="py-2 pr-3 font-mono">{item.port}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                <div className="bg-slate-900/50 rounded-lg p-4 space-y-2 text-sm">
                  <div className="flex items-center justify-between gap-4">
                    <span className="text-slate-400">监听队列 / Epoll</span>
                    <span className="text-slate-200 font-mono">
                      {form.nettyStartupConfig.tcpBackLog} / {form.nettyStartupConfig.useEpoll ? '开启' : '关闭'}
                    </span>
                  </div>
                  <div className="flex items-center justify-between gap-4">
                    <span className="text-slate-400">QUIC 最大双向 stream / 单 stream 缓冲</span>
                    <span className="text-slate-200 font-mono">
                      {form.nettyStartupConfig.quicMaxStreams} / {form.nettyStartupConfig.quicMaxStreamData} B
                    </span>
                  </div>
                </div>
                <p className="text-slate-500 text-xs">以上为节点级启动参数，各节点独立，修改 jmqtt.yml 并重启生效；端口相关配置不参与集群同步。</p>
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

              <ConfigSection title="集群配置（只读）" icon={Waypoints}>
                <ReadonlyRows
                  items={[
                    { label: '当前节点名称', value: form.clusterConfig.currentNodeName },
                    { label: '节点角色', value: form.clusterConfig.role },
                    { label: '本机地址', value: form.clusterConfig.localAddress },
                    { label: '发现端口 / 通信端口', value: `${form.clusterConfig.port} / ${form.clusterConfig.communicationPort}` },
                    { label: '发现 / 通信端口探测范围', value: `${form.clusterConfig.localPortRange} / ${form.clusterConfig.communicationPortRange}` },
                    {
                      label: '对外宣告地址',
                      value: form.clusterConfig.advertisedAddress
                        ? `${form.clusterConfig.advertisedAddress}（发现 ${form.clusterConfig.advertisedPort} / 通信 ${form.clusterConfig.advertisedCommunicationPort}）`
                        : '未配置'
                    },
                    { label: 'Ignite 日志 / 启动清理持久化', value: `${form.clusterConfig.igniteLogEnabled ? '开启' : '关闭'} / ${form.clusterConfig.cleanStorageOnStart ? '开启' : '关闭'}` },
                    { label: '种子节点', value: form.clusterConfig.seedNodes.join(', ') },
                    { label: '节点数据目录', value: form.clusterConfig.nodeStoragePath }
                  ]}
                />
                <p className="text-slate-500 text-xs">以上为节点级启动配置，各节点独立，不参与集群同步；需修改 jmqtt.yml 并重启生效。</p>
              </ConfigSection>

              {form.metrics && (
                <ConfigSection
                  title="消息统计配置"
                  icon={BarChart3}
                  onSave={submitMetrics}
                  saving={savingSection === 'metrics'}
                  dirty={metricsDirty()}
                  readonly={readonly}
                >
                  <ToggleItem
                    label="启用消息统计"
                    description="关闭后热路径直接跳过统计采集，已有累计与持久化数据保留"
                    checked={form.metrics.enabled}
                    disabled={readonly}
                    saving={switchingMetrics.enabled}
                    onChange={v => handleMetricsSwitch('enabled', v)}
                  />
                  <ToggleItem
                    label="累计持久化到 COLD 区"
                    description="每 flushIntervalSec 秒将增量原子累加到 jmqtt-metrics（COLD 持久化区），跨重启保留；关闭后仅内存统计"
                    checked={form.metrics.persist}
                    disabled={readonly}
                    saving={switchingMetrics.persist}
                    onChange={v => handleMetricsSwitch('persist', v)}
                  />
                  <ConfigItem label="速率窗口间隔（秒）" description="本地累加器的速率计算周期，1 ~ 60">
                    <input type="number" min={1} max={60} disabled={readonly}
                      value={form.metrics.tickIntervalSec}
                      onChange={e => updateMetricsField('tickIntervalSec', parseInt(e.target.value, 10) || 1)}
                      className={inputClass} />
                  </ConfigItem>
                  <ConfigItem label="累计落盘周期（秒）" description="增量写入 Ignite 的周期，1 ~ 300，越短崩溃丢失窗口越小">
                    <input type="number" min={1} max={300} disabled={readonly}
                      value={form.metrics.flushIntervalSec}
                      onChange={e => updateMetricsField('flushIntervalSec', parseInt(e.target.value, 10) || 5)}
                      className={inputClass} />
                  </ConfigItem>
                  <ConfigItem label="趋势保留秒数" description="节点级 1s 速率环形缓冲长度，10 ~ 600，仅内存不持久化">
                    <input type="number" min={10} max={600} disabled={readonly}
                      value={form.metrics.historySeconds}
                      onChange={e => updateMetricsField('historySeconds', parseInt(e.target.value, 10) || 60)}
                      className={inputClass} />
                  </ConfigItem>
                  <ConfigItem label="客户端维度空闲淘汰（秒）" description="超过该时长无消息的客户端从内存移除，COLD 区累计保留">
                    <input type="number" min={30} max={86400} disabled={readonly}
                      value={form.metrics.clientTtlSec}
                      onChange={e => updateMetricsField('clientTtlSec', parseInt(e.target.value, 10) || 300)}
                      className={inputClass} />
                  </ConfigItem>
                  <ConfigItem label="订阅维度空闲淘汰（秒）" description="超过该时长无消息的订阅从内存移除，COLD 区累计保留">
                    <input type="number" min={30} max={86400} disabled={readonly}
                      value={form.metrics.subscriptionTtlSec}
                      onChange={e => updateMetricsField('subscriptionTtlSec', parseInt(e.target.value, 10) || 300)}
                      className={inputClass} />
                  </ConfigItem>
                  <ConfigItem label="客户端维度跟踪软上限" description="超限后仅保留节点级统计，防止恶意海量 clientId 打爆内存">
                    <input type="number" min={100} max={500000} disabled={readonly}
                      value={form.metrics.maxTrackedClients}
                      onChange={e => updateMetricsField('maxTrackedClients', parseInt(e.target.value, 10) || 50000)}
                      className={inputClass} />
                  </ConfigItem>
                  <ConfigItem label="订阅维度跟踪软上限" description="超限后仅保留节点级统计，防止订阅维度内存无界增长">
                    <input type="number" min={100} max={1000000} disabled={readonly}
                      value={form.metrics.maxTrackedSubscriptions}
                      onChange={e => updateMetricsField('maxTrackedSubscriptions', parseInt(e.target.value, 10) || 100000)}
                      className={inputClass} />
                  </ConfigItem>
                  <ToggleItem
                    label="重连补发并入下行统计"
                    description="默认关闭：补发消息独立计数，避免与实时下行重复；开启后计入下行累计消息与流量"
                    checked={form.metrics.includeResendInDownlink}
                    disabled={readonly}
                    saving={switchingMetrics.includeResendInDownlink}
                    onChange={v => handleMetricsSwitch('includeResendInDownlink', v)}
                  />
                  <p className="text-slate-500 text-xs">
                    统计口径为 MQTT PUBLISH 应用层报文字节数，不含传输层帧头与控制报文。详细数据见「监控 → 消息统计」。
                  </p>
                </ConfigSection>
              )}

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
                      <p className="text-slate-200 font-medium">保存方式</p>
                      <p className="text-slate-500 text-sm">数值与文本配置点击所在区域右上角的「保存」生效；switch 开关切换后立即提交，无需保存。点击右上角「刷新」可重新加载集群当前配置。</p>
                      <p className="text-slate-500 text-sm mt-1">Netty 连接参数修改后同步到全部节点，但仅作用于之后建立的新连接；已建立连接保持原 socket 选项。</p>
                    </div>
                  </div>
                  <div className="flex items-start gap-3">
                    <AlertCircle className="w-5 h-5 text-amber-400 mt-0.5" />
                    <div>
                      <p className="text-slate-200 font-medium">生效范围</p>
                      <p className="text-slate-500 text-sm">QoS、报文大小、功能开关等对新连接/新报文立即生效；已建立连接沿用原配额。Netty 端口、启用开关、TLS、集群发现与 Ignite 数据区等启动期参数为节点级配置，需修改 jmqtt.yml 并重启。</p>
                    </div>
                  </div>
                </div>
              </ConfigSection>
          </div>
        </div>
      ) : (
        <ConfigSection
          title="外部 HTTP 认证"
          icon={Globe}
          onSave={submitExternalAuth}
          saving={savingSection === 'externalAuth'}
          dirty={externalAuthDirty()}
          readonly={readonly}
          headerExtra={<span className="text-xs text-slate-400">POST JSON · 集群同步</span>}
        >
          <ExternalAuthSection
            value={form.externalAuth}
            baseValue={config.externalAuth}
            readonly={readonly}
            saving={savingSection === 'externalAuth'}
            switching={switchingExternalAuth}
            onChange={next => updateConfig('externalAuth', next)}
            onSwitch={handleExternalAuthSwitch}
            onClearCache={() => {}}
          />
        </ConfigSection>
      )}
    </div>
  );
}
