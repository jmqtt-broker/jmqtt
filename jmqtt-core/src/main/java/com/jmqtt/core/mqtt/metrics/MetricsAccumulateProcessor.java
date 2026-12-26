package com.jmqtt.core.mqtt.metrics;

import org.apache.ignite.cache.CacheEntryProcessor;

import javax.cache.processor.MutableEntry;
import java.io.Serializable;

/**
 * 统计累计的 Ignite 原子增量处理器。
 *
 * <p>必须是静态顶层类且不使用 lambda / 捕获外部变量，否则 Ignite 反序列化时会触发
 * {@code java.lang.invoke.SerializedLambda} 异常（项目既有踩坑）。
 */
public class MetricsAccumulateProcessor implements CacheEntryProcessor<String, MetricsCounterSnapshot, Void>, Serializable {

    private static final long serialVersionUID = 1L;

    private final MetricsCounterSnapshot delta;

    public MetricsAccumulateProcessor(MetricsCounterSnapshot delta) {
        this.delta = delta;
    }

    @Override
    public Void process(MutableEntry<String, MetricsCounterSnapshot> entry, Object... args) {
        MetricsCounterSnapshot current = entry.getValue();
        if (current == null) {
            current = new MetricsCounterSnapshot();
        }
        current.addAll(delta);
        if (args != null && args.length > 0 && args[0] instanceof MetricsCounterSnapshot rate) {
            current.withRates(rate);
        }
        entry.setValue(current);
        return null;
    }
}
