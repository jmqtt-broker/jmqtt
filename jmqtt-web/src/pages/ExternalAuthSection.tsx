import React, { useCallback, useEffect, useState } from 'react';
import {
  AlertCircle,
  CheckCircle2,
  Eye,
  EyeOff,
  Play,
  Plus,
  RefreshCw,
  Trash2
} from 'lucide-react';
import {
  clearExternalAuthCache,
  getExternalAuthStats,
  testExternalAuth,
  type ExternalAuthDecision,
  type ExternalAuthForm,
  type ExternalAuthHeaderVO,
  type ExternalAuthStats,
  type ExternalAuthVO
} from '../api';

type ExternalSwitchKey = 'enabled' | 'cacheEnabled' | 'tlsInsecureSkipVerify';

const inputClass =
  'w-full px-3 py-2 bg-slate-700 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 disabled:opacity-50 disabled:cursor-not-allowed text-sm';

const PLACEHOLDER_HINT =
  '${clientId}、${username}、${password}、${remoteIp}、${protocolVersion}、${cleanStart}、${keepAlive}';

interface Props {
  value: ExternalAuthVO;
  baseValue: ExternalAuthVO;
  readonly: boolean;
  saving: boolean;
  switching: Partial<Record<ExternalSwitchKey, boolean>>;
  onChange: (next: ExternalAuthVO) => void;
  onSwitch: (key: ExternalSwitchKey, checked: boolean) => void;
  onClearCache: () => void;
}

/** 把当前表单完整转换为提交结构 */
export function toExternalAuthForm(v: ExternalAuthVO): ExternalAuthForm {
  return {
    enabled: v.enabled,
    url: v.url,
    mode: v.mode,
    failPolicy: v.failPolicy,
    headers: (v.headers || []).map(h => ({ name: h.name, value: h.value })),
    bodyTemplate: v.bodyTemplate,
    connectTimeoutMs: v.connectTimeoutMs,
    responseTimeoutMs: v.responseTimeoutMs,
    leaseTimeoutMs: v.leaseTimeoutMs,
    retries: v.retries,
    poolMaxTotal: v.poolMaxTotal,
    poolMaxPerRoute: v.poolMaxPerRoute,
    idleTimeoutMs: v.idleTimeoutMs,
    maxConnLifeMs: v.maxConnLifeMs,
    validateAfterInactivityMs: v.validateAfterInactivityMs,
    tlsInsecureSkipVerify: v.tlsInsecureSkipVerify,
    cacheEnabled: v.cacheEnabled,
    cacheSuccessTtlSec: v.cacheSuccessTtlSec,
    cacheDenyTtlSec: v.cacheDenyTtlSec,
    cacheMaxSize: v.cacheMaxSize
  };
}

const SwitchRow: React.FC<{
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
      {description && <p className="text-slate-500 text-sm mt-1">{description}</p>}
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

/** 敏感值输入框：默认掩码显示，右侧按钮可切换明文/密文 */
const MaskedInput: React.FC<{
  value: string;
  placeholder?: string;
  disabled?: boolean;
  title?: string;
  onChange: (v: string) => void;
}> = ({ value, placeholder, disabled, title, onChange }) => {
  const [visible, setVisible] = useState(false);
  return (
    <div className="relative flex-1">
      <input
        type={visible ? 'text' : 'password'}
        value={value}
        placeholder={placeholder}
        disabled={disabled}
        title={title}
        onChange={e => onChange(e.target.value)}
        className={`${inputClass} pr-9`}
      />
      <button
        type="button"
        onClick={() => setVisible(v => !v)}
        title={visible ? '隐藏' : '显示'}
        aria-label={visible ? '隐藏' : '显示'}
        className="absolute right-2 top-1/2 -translate-y-1/2 z-10 p-1 rounded text-slate-400 hover:text-slate-100 hover:bg-slate-600"
      >
        {visible ? <EyeOff className="w-4 h-4" /> : <Eye className="w-4 h-4" />}
      </button>
    </div>
  );
};

const NumberField: React.FC<{
  label: string;
  description?: string;
  value: number;
  min: number;
  max: number;
  unit?: string;
  disabled?: boolean;
  onChange: (v: number) => void;
}> = ({ label, description, value, min, max, unit, disabled, onChange }) => (
  <div className="space-y-1.5">
    <label className="text-slate-300 text-sm font-medium block">{label}</label>
    {description && <p className="text-slate-500 text-xs">{description}</p>}
    <div className="flex items-center gap-2">
      <input
        type="number"
        value={value ?? min}
        min={min}
        max={max}
        disabled={disabled}
        onChange={e => onChange(parseInt(e.target.value, 10) || 0)}
        className={inputClass}
      />
      {unit && <span className="text-slate-400 text-xs shrink-0">{unit}</span>}
    </div>
  </div>
);

export default function ExternalAuthSection({
  value, baseValue, readonly, saving, switching, onChange, onSwitch, onClearCache
}: Props) {
  const [stats, setStats] = useState<ExternalAuthStats | null>(null);
  const [testForm, setTestForm] = useState({
    clientId: 'test-client',
    username: 'test-user',
    password: 'test-password',
    remoteIp: '127.0.0.1'
  });
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState<ExternalAuthDecision | null>(null);
  const [testError, setTestError] = useState<string | null>(null);
  const [clearing, setClearing] = useState(false);

  const loadStats = useCallback(async () => {
    try {
      setStats(await getExternalAuthStats());
    } catch {
      // 统计加载失败不影响配置编辑
    }
  }, []);

  useEffect(() => {
    loadStats();
  }, [loadStats]);

  const patch = (partial: Partial<ExternalAuthVO>) => onChange({ ...value, ...partial });

  const updateHeader = (idx: number, field: keyof ExternalAuthHeaderVO, v: string) => {
    const next = [...(value.headers || [])];
    next[idx] = { ...next[idx], [field]: v };
    patch({ headers: next });
  };

  const addHeader = () => {
    patch({ headers: [...(value.headers || []), { name: '', value: '', configured: false }] });
  };

  const removeHeader = (idx: number) => {
    patch({ headers: (value.headers || []).filter((_, i) => i !== idx) });
  };

  const runTest = async () => {
    setTesting(true);
    setTestError(null);
    setTestResult(null);
    try {
      const result = await testExternalAuth({
        ...testForm,
        externalAuth: toExternalAuthForm(value)
      });
      setTestResult(result);
      await loadStats();
    } catch (e: any) {
      setTestError(e?.message || '测试请求失败');
    } finally {
      setTesting(false);
    }
  };

  const clearCache = async () => {
    setClearing(true);
    try {
      setStats(await clearExternalAuthCache());
      onClearCache();
    } catch (e: any) {
      setTestError(e?.message || '清空缓存失败');
    } finally {
      setClearing(false);
    }
  };

  const dirty = JSON.stringify(toExternalAuthForm(value)) !== JSON.stringify(toExternalAuthForm(baseValue));

  return (
    <div className="space-y-6">
      <SwitchRow
        label="启用外部 HTTP 认证"
        description="设备连接时以 POST JSON 调用外部认证服务；关闭时完全沿用本地认证"
        checked={value.enabled}
        disabled={readonly}
        saving={!!switching.enabled}
        onChange={checked => onSwitch('enabled', checked)}
      />

      <div className={`space-y-5 ${value.enabled ? '' : 'opacity-60'}`}>
        <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
          <div className="md:col-span-2 space-y-1.5">
            <label className="text-slate-300 text-sm font-medium block">认证服务 URL</label>
            <p className="text-slate-500 text-xs">仅支持 http:// 或 https://，方法固定为 POST + JSON</p>
            <input
              type="text"
              value={value.url}
              disabled={readonly || saving}
              onChange={e => patch({ url: e.target.value })}
              placeholder="https://auth.example.com/mqtt/verify"
              className={inputClass}
            />
          </div>
          <div className="space-y-1.5">
            <label className="text-slate-300 text-sm font-medium block">认证模式</label>
            <p className="text-slate-500 text-xs">REPLACE 为默认，跳过本地密码校验</p>
            <select
              value={value.mode}
              disabled={readonly || saving}
              onChange={e => patch({ mode: e.target.value as 'APPEND' | 'REPLACE' })}
              className={inputClass}
            >
              <option value="REPLACE">REPLACE（外部替代本地密码）</option>
              <option value="APPEND">APPEND（本地通过后追加校验）</option>
            </select>
          </div>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
          <div className="space-y-1.5">
            <label className="text-slate-300 text-sm font-medium block">异常兜底策略</label>
            <p className="text-slate-500 text-xs">超时/5xx/非 JSON 时的处理</p>
            <select
              value={value.failPolicy}
              disabled={readonly || saving}
              onChange={e => patch({ failPolicy: e.target.value as 'DENY' | 'ALLOW' })}
              className={inputClass}
            >
              <option value="DENY">DENY（拒绝，5.0 返回 0x88）</option>
              <option value="ALLOW">ALLOW（放行并记录告警）</option>
            </select>
          </div>
          <div className="md:col-span-2 flex items-end">
            <p className="text-slate-500 text-xs leading-relaxed">
              内置管理员（yml 中配置的 broker.user）无论 APPEND 还是 REPLACE 均始终走本地密码校验，且不调用外部服务；匿名连接由「允许匿名连接」控制，不调用外部服务。
            </p>
          </div>
        </div>

        <div className="space-y-2">
          <div className="flex items-center justify-between">
            <div>
              <label className="text-slate-300 text-sm font-medium">静态请求头</label>
              <p className="text-slate-500 text-xs">回显已配置明文值（默认掩码，可点右侧眼睛查看）；禁止 Host / Content-Length / Connection</p>
            </div>
            <button
              type="button"
              disabled={readonly || saving}
              onClick={addHeader}
              className="flex items-center gap-1 px-2.5 py-1 text-xs bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg disabled:opacity-40"
            >
              <Plus className="w-3.5 h-3.5" /> 添加请求头
            </button>
          </div>
          <div className="space-y-2">
            {(value.headers || []).map((h, idx) => (
              <div key={idx} className="flex items-center gap-2">
                <input
                  type="text"
                  value={h.name}
                  disabled={readonly || saving}
                  onChange={e => updateHeader(idx, 'name', e.target.value)}
                  placeholder="Header-Name"
                  className={`${inputClass} flex-1`}
                />
                <MaskedInput
                  value={h.value}
                  disabled={readonly || saving}
                  onChange={v => updateHeader(idx, 'value', v)}
                  placeholder="Header-Value"
                  title={h.configured ? '留空并保存将清空该请求头值' : undefined}
                />
                <button
                  type="button"
                  disabled={readonly || saving}
                  onClick={() => removeHeader(idx)}
                  title="删除该请求头"
                  className="p-2 text-slate-400 hover:text-red-400 disabled:opacity-40"
                >
                  <Trash2 className="w-4 h-4" />
                </button>
              </div>
            ))}
            {!(value.headers || []).length && (
              <p className="text-slate-500 text-xs">暂无额外请求头，将仅发送 Content-Type: application/json</p>
            )}
          </div>
        </div>

        <div className="space-y-1.5">
          <label className="text-slate-300 text-sm font-medium block">请求体模板（JSON）</label>
          <p className="text-slate-500 text-xs">支持占位符：{PLACEHOLDER_HINT}</p>
          <textarea
            rows={4}
            value={value.bodyTemplate}
            disabled={readonly || saving}
            onChange={e => patch({ bodyTemplate: e.target.value })}
            className={`${inputClass} font-mono`}
          />
        </div>

        <div className="pt-3 border-t border-slate-700/60 space-y-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <h4 className="text-slate-300 font-medium text-sm">接口返回示例与说明</h4>
            <span className="text-xs text-slate-500 font-mono">POST · Content-Type: application/json</span>
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-3 gap-3">
            <div className="bg-slate-900/60 border border-emerald-500/25 rounded-lg p-3 space-y-2">
              <div className="flex items-center gap-2 text-xs">
                <CheckCircle2 className="w-3.5 h-3.5 text-emerald-400" />
                <span className="text-emerald-300 font-medium">放行（HTTP 200）</span>
              </div>
              <pre className="text-xs font-mono text-slate-300 leading-relaxed overflow-x-auto">{`{
  "allow": true,
  "message": "ok"
}`}</pre>
            </div>
            <div className="bg-slate-900/60 border border-red-500/25 rounded-lg p-3 space-y-2">
              <div className="flex items-center gap-2 text-xs">
                <AlertCircle className="w-3.5 h-3.5 text-red-400" />
                <span className="text-red-300 font-medium">拒绝（HTTP 200）</span>
              </div>
              <pre className="text-xs font-mono text-slate-300 leading-relaxed overflow-x-auto">{`{
  "allow": false,
  "message": "账号或密码错误"
}`}</pre>
            </div>
            <div className="bg-slate-900/60 border border-amber-500/25 rounded-lg p-3 space-y-2">
              <div className="flex items-center gap-2 text-xs">
                <AlertCircle className="w-3.5 h-3.5 text-amber-400" />
                <span className="text-amber-300 font-medium">拒绝（HTTP 401 / 403）</span>
              </div>
              <pre className="text-xs font-mono text-slate-300 leading-relaxed overflow-x-auto">{`{
  "message": "invalid credentials"
}`}</pre>
            </div>
          </div>

          <div className="bg-slate-900/40 border border-slate-700/60 rounded-lg overflow-hidden">
            <table className="w-full text-xs text-left">
              <thead className="bg-slate-800/70 text-slate-400">
                <tr>
                  <th className="px-3 py-2 font-medium">外部服务响应</th>
                  <th className="px-3 py-2 font-medium">判定结果</th>
                  <th className="px-3 py-2 font-medium">MQTT CONNACK</th>
                  <th className="px-3 py-2 font-medium">缓存</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-700/50 text-slate-300">
                <tr>
                  <td className="px-3 py-2 font-mono">200 + allow: true</td>
                  <td className="px-3 py-2 text-emerald-400">放行</td>
                  <td className="px-3 py-2 font-mono">—</td>
                  <td className="px-3 py-2">按允许 TTL</td>
                </tr>
                <tr>
                  <td className="px-3 py-2 font-mono">200 + allow: false</td>
                  <td className="px-3 py-2 text-red-400">拒绝</td>
                  <td className="px-3 py-2 font-mono">5.0: 0x87 / 3.x: 0x05</td>
                  <td className="px-3 py-2">按拒绝 TTL</td>
                </tr>
                <tr>
                  <td className="px-3 py-2 font-mono">401 / 403</td>
                  <td className="px-3 py-2 text-red-400">拒绝（allow 可省略）</td>
                  <td className="px-3 py-2 font-mono">5.0: 0x87 / 3.x: 0x05</td>
                  <td className="px-3 py-2">按拒绝 TTL</td>
                </tr>
                <tr>
                  <td className="px-3 py-2">超时 / 连接失败 / 其他状态码 / 非 JSON 或缺 allow / 响应超 16KB</td>
                  <td className="px-3 py-2 text-amber-400">按「异常兜底策略」</td>
                  <td className="px-3 py-2 font-mono">DENY: 5.0 0x88 / 3.x 0x03</td>
                  <td className="px-3 py-2 text-slate-500">不缓存</td>
                </tr>
              </tbody>
            </table>
          </div>

          <ul className="text-slate-500 text-xs space-y-1 leading-relaxed list-disc pl-4">
            <li><span className="text-slate-400 font-mono">allow</span> 为必填布尔字段（HTTP 200 时），<span className="text-slate-400 font-mono">message</span> 可选，仅记录日志并在「测试连接」中展示，超过 200 字符将截断；响应体上限 16KB。</li>
            <li>认证缓存 Key 基于凭据摘要与配置指纹（URL、请求头、模板等任一变化即自动失效），黑名单与 ACL 不受缓存影响，始终实时判定。</li>
            <li>内置管理员（yml 中 <span className="text-slate-400 font-mono">broker.user</span>）与匿名连接不会调用该接口；SCRAM 增强认证本地校验通过后同样会追加调用。</li>
          </ul>
        </div>

        <div className="pt-3 border-t border-slate-700/60 space-y-3">
          <h4 className="text-slate-300 font-medium text-sm">超时与重试</h4>
          <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
            <NumberField label="建连超时" value={value.connectTimeoutMs} min={100} max={10000} unit="ms"
              disabled={readonly || saving} onChange={v => patch({ connectTimeoutMs: v })} />
            <NumberField label="响应超时" value={value.responseTimeoutMs} min={100} max={30000} unit="ms"
              disabled={readonly || saving} onChange={v => patch({ responseTimeoutMs: v })} />
            <NumberField label="连接池等待超时" value={value.leaseTimeoutMs} min={50} max={5000} unit="ms"
              disabled={readonly || saving} onChange={v => patch({ leaseTimeoutMs: v })} />
            <NumberField label="建连失败重试" value={value.retries} min={0} max={2} unit="次"
              disabled={readonly || saving} onChange={v => patch({ retries: v })} />
          </div>
        </div>

        <div className="pt-3 border-t border-slate-700/60 space-y-3">
          <h4 className="text-slate-300 font-medium text-sm">HTTP 连接池</h4>
          <div className="grid grid-cols-2 md:grid-cols-3 gap-4">
            <NumberField label="最大连接数" value={value.poolMaxTotal} min={1} max={2000}
              disabled={readonly || saving} onChange={v => patch({ poolMaxTotal: v })} />
            <NumberField label="单路由最大连接数" value={value.poolMaxPerRoute} min={1} max={2000}
              disabled={readonly || saving} onChange={v => patch({ poolMaxPerRoute: v })} />
            <NumberField label="空闲连接回收" value={Math.round(value.idleTimeoutMs / 1000)} min={1} max={3600} unit="秒"
              disabled={readonly || saving} onChange={v => patch({ idleTimeoutMs: v * 1000 })} />
            <NumberField label="连接最大存活" value={Math.round(value.maxConnLifeMs / 1000)} min={1} max={3600} unit="秒"
              disabled={readonly || saving} onChange={v => patch({ maxConnLifeMs: v * 1000 })} />
            <NumberField label="复用前校验间隔" value={value.validateAfterInactivityMs} min={0} max={60000} unit="ms"
              disabled={readonly || saving} onChange={v => patch({ validateAfterInactivityMs: v })} />
            <div className="flex items-end pb-1">
              <SwitchRow
                label="跳过 TLS 证书校验"
                checked={!!value.tlsInsecureSkipVerify}
                disabled={readonly}
                saving={!!switching.tlsInsecureSkipVerify}
                onChange={checked => onSwitch('tlsInsecureSkipVerify', checked)}
              />
            </div>
          </div>
        </div>

        <div className="pt-3 border-t border-slate-700/60 space-y-3">
          <div className="flex items-center justify-between gap-3">
            <h4 className="text-slate-300 font-medium text-sm">认证结果缓存</h4>
            <button
              type="button"
              onClick={loadStats}
              title="刷新统计"
              className="p-1.5 text-slate-400 hover:text-blue-400"
            >
              <RefreshCw className="w-4 h-4" />
            </button>
          </div>
          <SwitchRow
            label="启用认证缓存"
            description="按凭据摘要与配置指纹缓存明确的允许/拒绝结果，降低外部服务 QPS；异常结果不缓存"
            checked={!!value.cacheEnabled}
            disabled={readonly}
            saving={!!switching.cacheEnabled}
            onChange={checked => onSwitch('cacheEnabled', checked)}
          />
          <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
            <NumberField label="允许结果 TTL" value={value.cacheSuccessTtlSec} min={0} max={3600} unit="秒（0=不缓存）"
              disabled={readonly || saving} onChange={v => patch({ cacheSuccessTtlSec: v })} />
            <NumberField label="拒绝结果 TTL" value={value.cacheDenyTtlSec} min={0} max={600} unit="秒（0=不缓存）"
              disabled={readonly || saving} onChange={v => patch({ cacheDenyTtlSec: v })} />
            <NumberField label="最大缓存条目" value={value.cacheMaxSize} min={100} max={100000} unit="条"
              disabled={readonly || saving} onChange={v => patch({ cacheMaxSize: v })} />
          </div>
          {stats && (
            <div className="bg-slate-900/50 rounded-lg p-3 flex flex-wrap items-center justify-between gap-3 text-xs">
              <div className="flex flex-wrap gap-x-5 gap-y-1 text-slate-400">
                <span>总调用 <b className="text-slate-200 font-mono">{stats.total}</b></span>
                <span>放行 <b className="text-emerald-400 font-mono">{stats.allow}</b></span>
                <span>拒绝 <b className="text-red-400 font-mono">{stats.deny}</b></span>
                <span>异常 <b className="text-amber-400 font-mono">{stats.error}</b></span>
                <span>超时 <b className="text-amber-400 font-mono">{stats.timeout}</b></span>
                <span>缓存命中 <b className="text-blue-400 font-mono">{stats.cacheHit}</b></span>
                <span>缓存条目 <b className="text-slate-200 font-mono">{stats.cacheSize}</b></span>
                <span>连接池活跃 <b className="text-slate-200 font-mono">{stats.poolActive}</b></span>
              </div>
              <button
                type="button"
                disabled={readonly || clearing}
                onClick={clearCache}
                className="px-2.5 py-1 bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg disabled:opacity-40"
              >
                {clearing ? '清空中...' : '清空本节点缓存'}
              </button>
            </div>
          )}
        </div>

        <div className="pt-3 border-t border-slate-700/60 space-y-3">
          <h4 className="text-slate-300 font-medium text-sm">测试连接（使用当前表单配置，不落库）</h4>
          <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
            {(['clientId', 'username', 'password', 'remoteIp'] as const).map(key => (
              <div key={key} className="space-y-1">
                <label className="text-slate-400 text-xs uppercase">{key}</label>
                {key === 'password' ? (
                  <MaskedInput
                    value={testForm[key]}
                    onChange={v => setTestForm(prev => ({ ...prev, password: v }))}
                  />
                ) : (
                  <input
                    type="text"
                    value={testForm[key]}
                    onChange={e => setTestForm(prev => ({ ...prev, [key]: e.target.value }))}
                    className={inputClass}
                  />
                )}
              </div>
            ))}
          </div>
          <div className="flex items-center gap-3">
            <button
              type="button"
              disabled={readonly || testing}
              onClick={runTest}
              className="flex items-center gap-1.5 px-3 py-1.5 text-sm bg-slate-700 hover:bg-slate-600 text-slate-200 rounded-lg disabled:opacity-40"
            >
              <Play className="w-4 h-4" />
              {testing ? '测试中...' : '测试连接'}
            </button>
            {dirty && <span className="text-xs text-amber-400">当前有未保存修改，测试将使用编辑中的配置</span>}
          </div>
          {testError && (
            <div className="p-3 rounded-lg bg-red-500/20 text-red-400 text-xs flex items-center gap-2">
              <AlertCircle className="w-4 h-4 shrink-0" /> {testError}
            </div>
          )}
          {testResult && (
            <div className={`p-3 rounded-lg text-xs space-y-2 ${testResult.allowed
              ? 'bg-emerald-500/15 text-emerald-300 border border-emerald-500/30'
              : 'bg-red-500/15 text-red-300 border border-red-500/30'}`}>
              <div className="flex items-center gap-2 font-medium">
                {testResult.allowed ? <CheckCircle2 className="w-4 h-4" /> : <AlertCircle className="w-4 h-4" />}
                <span>{testResult.allowed ? '判定：放行' : '判定：拒绝'}</span>
                <span className="font-mono opacity-80">
                  HTTP {testResult.httpStatus || '-'} · {testResult.elapsedMs}ms · {testResult.reason}
                </span>
              </div>
              {testResult.message && <p>服务返回：{testResult.message}</p>}
              {testResult.renderedBody && (
                <p className="font-mono opacity-80 break-all">请求体：{testResult.renderedBody}</p>
              )}
              {testResult.responsePreview && (
                <p className="font-mono opacity-80 break-all">响应预览：{testResult.responsePreview}</p>
              )}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
