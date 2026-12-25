import React, { useCallback, useEffect, useState } from 'react';
import { AnimatePresence, motion } from 'framer-motion';
import { AlertCircle, CheckCircle2, RefreshCw, Settings, X } from 'lucide-react';
import {
  getBrokerConfig,
  updateBrokerConfig,
  type BrokerConfigForm,
  type BrokerConfigVO
} from '../api';

/** 可在业务页面设置抽屉中维护的 BrokerConfig 字段 */
export type SettingsKey =
  | 'enableDelayPub'
  | 'maxDelayPubConcurrency'
  | 'maxOfflineMsgNum'
  | 'defaultSessionTimeout'
  | 'retainAvailable'
  | 'wildcardSubscriptionAvailable'
  | 'sharedSubscriptionAvailable'
  | 'subscriptionIdentifierAvailable'
  | 'maxSubscriptionsPerClient'
  | 'maxSubscriptionLevel';

export interface SettingsField {
  key: SettingsKey;
  label: string;
  description?: string;
  type: 'switch' | 'number';
  min?: number;
  max?: number;
  unit?: string;
}

interface Props {
  open: boolean;
  title: string;
  subtitle?: string;
  fields: SettingsField[];
  /** 非超级用户只读 */
  readonly: boolean;
  onClose: () => void;
}

const inputClass =
  'w-full px-3 py-2 bg-slate-900 border border-slate-600 rounded-lg text-white focus:outline-none focus:border-blue-500 disabled:opacity-50 disabled:cursor-not-allowed text-sm';

export default function PageSettingsDrawer({
  open, title, subtitle, fields, readonly, onClose
}: Props) {
  const [loading, setLoading] = useState(false);
  const [values, setValues] = useState<Partial<BrokerConfigVO>>({});
  const [baseline, setBaseline] = useState<Partial<BrokerConfigVO>>({});
  const [saving, setSaving] = useState(false);
  const [switchingKey, setSwitchingKey] = useState<SettingsKey | null>(null);
  const [error, setError] = useState('');
  const [saved, setSaved] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    setError('');
    setSaved(false);
    try {
      const cfg = await getBrokerConfig();
      const picked: Partial<BrokerConfigVO> = {};
      for (const f of fields) {
        (picked as Record<string, unknown>)[f.key] = cfg[f.key];
      }
      setValues(picked);
      setBaseline(picked);
    } catch (e) {
      setError(e instanceof Error ? e.message : '加载配置失败');
    } finally {
      setLoading(false);
    }
    // fields 由各页面以常量定义，打开抽屉时重新加载即可
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open]);

  useEffect(() => {
    if (open) load();
  }, [open, load]);

  const patch = (key: SettingsKey, value: number | boolean) => {
    setValues(prev => ({ ...prev, [key]: value }));
    setSaved(false);
  };

  /** switch 开关切换后立即生效并同步集群 */
  const toggleSwitch = async (field: SettingsField, checked: boolean) => {
    if (readonly || switchingKey) return;
    setSwitchingKey(field.key);
    setError('');
    setSaved(false);
    const previous = values[field.key];
    patch(field.key, checked);
    try {
      const updated = await updateBrokerConfig({ [field.key]: checked } as BrokerConfigForm);
      const next: Partial<BrokerConfigVO> = { ...values, [field.key]: updated[field.key] };
      setValues(next);
      setBaseline(next);
      setSaved(true);
    } catch (e) {
      setValues(prev => ({ ...prev, [field.key]: previous }));
      setError(e instanceof Error ? e.message : '更新配置失败');
    } finally {
      setSwitchingKey(null);
    }
  };

  const hasChange = fields.some(f => {
    if (f.type === 'switch') return false;
    return values[f.key] !== baseline[f.key];
  });

  const save = async () => {
    if (readonly || saving || switchingKey) return;
    const changes: BrokerConfigForm = {};
    for (const f of fields) {
      if (f.type === 'switch') continue;
      if (values[f.key] !== baseline[f.key]) {
        (changes as Record<string, unknown>)[f.key] = values[f.key];
      }
    }
    if (Object.keys(changes).length === 0) {
      setError('没有需要保存的修改');
      return;
    }
    setSaving(true);
    setError('');
    setSaved(false);
    try {
      const updated = await updateBrokerConfig(changes);
      const next = { ...values };
      for (const f of fields) {
        (next as Record<string, unknown>)[f.key] = updated[f.key];
      }
      setValues(next);
      setBaseline(next);
      setSaved(true);
    } catch (e) {
      setError(e instanceof Error ? e.message : '保存配置失败');
    } finally {
      setSaving(false);
    }
  };

  return (
    <AnimatePresence>
      {open && (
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
            className="fixed right-0 top-0 h-full w-[460px] max-w-full bg-slate-800 border-l border-slate-700 z-50 flex flex-col"
          >
            <div className="flex items-center justify-between px-6 py-5 border-b border-slate-700">
              <div className="flex items-center gap-3">
                <Settings className="w-5 h-5 text-blue-400" />
                <div>
                  <h3 className="text-lg font-semibold text-white">{title}</h3>
                  {subtitle && <p className="text-xs text-slate-400 mt-0.5">{subtitle}</p>}
                </div>
              </div>
              <button
                onClick={onClose}
                className="p-2 text-slate-400 hover:text-white hover:bg-slate-700 rounded-lg transition-colors"
                title="关闭"
              >
                <X className="w-5 h-5" />
              </button>
            </div>

            <div className="flex-1 overflow-y-auto px-6 py-5 space-y-5">
              {readonly && (
                <div className="p-3 rounded-lg bg-amber-500/10 border border-amber-500/30 text-amber-300 text-xs flex items-center gap-2">
                  <AlertCircle className="w-4 h-4 shrink-0" />
                  当前账户不是超级用户，仅可查看配置。
                </div>
              )}
              {error && (
                <div className="p-3 rounded-lg bg-red-500/15 border border-red-500/30 text-red-300 text-xs flex items-center gap-2">
                  <AlertCircle className="w-4 h-4 shrink-0" />
                  {error}
                </div>
              )}
              {saved && !error && (
                <div className="p-3 rounded-lg bg-emerald-500/15 border border-emerald-500/30 text-emerald-300 text-xs flex items-center gap-2">
                  <CheckCircle2 className="w-4 h-4 shrink-0" />
                  已保存并同步到集群全部节点
                </div>
              )}

              {loading ? (
                <div className="text-center py-10 text-slate-500 text-sm">正在加载配置...</div>
              ) : (
                fields.map(field => {
                  const value = values[field.key];
                  if (field.type === 'switch') {
                    return (
                      <div key={field.key} className="flex items-center justify-between gap-4 pb-4 border-b border-slate-700/60">
                        <div className="flex-1">
                          <label className="text-slate-200 font-medium text-sm flex items-center gap-2">
                            {field.label}
                            {switchingKey === field.key && <RefreshCw className="w-3.5 h-3.5 text-blue-400 animate-spin" />}
                          </label>
                          {field.description && <p className="text-slate-500 text-xs mt-1">{field.description}</p>}
                        </div>
                        <button
                          type="button"
                          disabled={readonly || !!switchingKey}
                          onClick={() => toggleSwitch(field, !Boolean(value))}
                          title="切换后立即生效并同步到全部节点"
                          className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors disabled:opacity-50 disabled:cursor-not-allowed ${
                            value ? 'bg-blue-500' : 'bg-slate-600'
                          }`}
                        >
                          <span
                            className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform ${
                              value ? 'translate-x-6' : 'translate-x-1'
                            }`}
                          />
                        </button>
                      </div>
                    );
                  }
                  return (
                    <div key={field.key} className="space-y-1.5 pb-4 border-b border-slate-700/60">
                      <label className="text-slate-200 font-medium text-sm block">{field.label}</label>
                      {field.description && <p className="text-slate-500 text-xs">{field.description}</p>}
                      <div className="flex items-center gap-2">
                        <input
                          type="number"
                          value={typeof value === 'number' ? value : ''}
                          min={field.min}
                          max={field.max}
                          disabled={readonly || loading}
                          onChange={e => patch(field.key, parseInt(e.target.value, 10) || 0)}
                          className={inputClass}
                        />
                        {field.unit && <span className="text-slate-400 text-xs shrink-0">{field.unit}</span>}
                      </div>
                    </div>
                  );
                })
              )}
              <p className="text-slate-500 text-xs leading-relaxed">
                开关切换后立即生效；数值配置点击「保存」生效。所有修改写入集群全局配置并同步到全部节点，无需重启。
              </p>
            </div>

            <div className="flex items-center justify-end gap-3 px-6 py-4 border-t border-slate-700">
              <button
                onClick={onClose}
                className="px-4 py-2 text-slate-300 hover:text-white transition-colors text-sm"
              >
                关闭
              </button>
              <button
                onClick={save}
                disabled={readonly || loading || saving || !!switchingKey || !hasChange}
                className="px-4 py-2 bg-blue-500 hover:bg-blue-600 text-white rounded-lg text-sm transition-colors disabled:opacity-40 disabled:cursor-not-allowed disabled:hover:bg-blue-500"
              >
                {saving ? '保存中...' : '保存'}
              </button>
            </div>
          </motion.div>
        </>
      )}
    </AnimatePresence>
  );
}
