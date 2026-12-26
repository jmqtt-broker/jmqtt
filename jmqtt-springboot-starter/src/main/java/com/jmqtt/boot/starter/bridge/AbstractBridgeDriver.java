package com.jmqtt.boot.starter.bridge;

import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.core.mqtt.bridge.PublishEvent;
import com.jmqtt.core.mqtt.helper.TopicFilterUtil;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * Sink 驱动公共骨架：有界队列 + 重试退避 + 熔断 + 指标。
 *
 * <p>每个桥接器独立一个虚拟线程 worker，失败不会阻塞 Broker 收发主链路；
 * 队列满时按丢弃策略计数并告警，避免无界内存堆积。
 */
@Slf4j
public abstract class AbstractBridgeDriver implements BridgeDriver {

    protected volatile BridgeDefinition def;
    protected volatile List<BridgeRule> rules = List.of();
    protected volatile BridgeContext ctx;
    protected final AtomicBoolean running = new AtomicBoolean(false);
    protected final AtomicReference<String> status = new AtomicReference<>("STOPPED");

    private BlockingQueue<SinkTask> queue;
    private Thread worker;
    private final AtomicInteger consecutiveFailures = new AtomicInteger();
    private volatile long circuitOpenUntil = 0L;

    private int maxRetries = 3;
    private long retryBackoffMs = 500L;
    private int circuitBreakThreshold = 5;
    private long circuitBreakMs = 30_000L;

    protected static final class SinkTask {
        final BridgeRule rule;
        final PublishEvent event;

        SinkTask(BridgeRule rule, PublishEvent event) {
            this.rule = rule;
            this.event = event;
        }
    }

    @Override
    public void start(BridgeDefinition def, List<BridgeRule> rules, BridgeContext ctx) {
        this.def = def;
        this.rules = rules == null ? List.of() : List.copyOf(rules);
        this.ctx = ctx;
        this.maxRetries = intConfig(def, "maxRetries", 3, 0, 20);
        this.retryBackoffMs = longConfig(def, "retryBackoffMs", 500L, 10L, 60_000L);
        this.circuitBreakThreshold = intConfig(def, "circuitBreakThreshold", 5, 1, 1000);
        this.circuitBreakMs = longConfig(def, "circuitBreakMs", 30_000L, 1000L, 600_000L);
        int capacity = intConfig(def, "queueCapacity", 1024, 16, 100_000);
        this.queue = new ArrayBlockingQueue<>(capacity);
        if (!running.compareAndSet(false, true)) {
            return;
        }
        doStart(def, this.rules, ctx);
        boolean hasSink = this.rules.stream().anyMatch(r ->
                r.isEnabled() && BridgeRule.DIRECTION_SINK.equals(r.getDirection()));
        if (hasSink) {
            this.worker = Thread.ofVirtual().name("jmqtt-bridge-" + def.getId()).unstarted(this::drainLoop);
            this.worker.start();
        }
        status.set("CONNECTED");
        ctx.onStatus("RUNNING", null);
        log.info("[Bridge] started, id={}, name={}, type={}, sinks={}, sources={}",
                def.getId(), def.getName(), def.getType(),
                this.rules.stream().filter(r -> r.isEnabled() && BridgeRule.DIRECTION_SINK.equals(r.getDirection())).count(),
                this.rules.stream().filter(r -> r.isEnabled() && BridgeRule.DIRECTION_SOURCE.equals(r.getDirection())).count());
    }

    /** Sink 驱动可覆写以预热连接；Source 驱动覆写以启动消费者 */
    protected void doStart(BridgeDefinition def, List<BridgeRule> rules, BridgeContext ctx) {
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        doStop();
        if (worker != null) {
            worker.interrupt();
            worker = null;
        }
        if (queue != null) {
            queue.clear();
        }
        status.set("STOPPED");
        if (ctx != null) {
            ctx.onStatus("STOPPED", null);
        }
        log.info("[Bridge] stopped, id={}", def == null ? "-" : def.getId());
    }

    protected void doStop() {
    }

    @Override
    public void onPublish(PublishEvent event) {
        if (!running.get() || queue == null || event == null) {
            return;
        }
        // 防环：任何由 Source 桥接器注入的消息都不再进入 Sink
        if (event.getOriginBridgeId() != null) {
            return;
        }
        String topic = event.getTopic();
        if (topic == null) {
            return;
        }
        for (BridgeRule rule : rules) {
            if (rule.isEnabled() && BridgeRule.DIRECTION_SINK.equals(rule.getDirection())
                    && TopicFilterUtil.isMatch(topic, rule.getTopicFilter())) {
                if (!queue.offer(new SinkTask(rule, event))) {
                    ctx.onDrop();
                    log.warn("[Bridge] sink queue full, dropped, bridgeId={}, topic={}",
                            def == null ? "-" : def.getId(), topic);
                }
            }
        }
    }

    private void drainLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                SinkTask task = queue.poll(500, TimeUnit.MILLISECONDS);
                if (task == null) {
                    continue;
                }
                if (System.currentTimeMillis() < circuitOpenUntil) {
                    ctx.onDrop();
                    continue;
                }
                deliverWithRetry(task);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.warn("[Bridge] drain loop error, bridgeId={}", def == null ? "-" : def.getId(), e);
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));
            }
        }
    }

    private void deliverWithRetry(SinkTask task) {
        Exception last = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            if (!running.get()) {
                return;
            }
            try {
                deliver(task.rule, task.event);
                consecutiveFailures.set(0);
                ctx.onSuccess();
                status.set("CONNECTED");
                ctx.onStatus("RUNNING", null);
                return;
            } catch (Exception e) {
                last = e;
                if (attempt < maxRetries) {
                    ctx.onRetry();
                    log.warn("[Bridge] deliver retry {}/{}, bridgeId={}, topic={}",
                            attempt + 1, maxRetries, def.getId(), task.event.getTopic(), e);
                    try {
                        Thread.sleep(retryBackoffMs * (1L << attempt));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
        ctx.onFailure(last == null ? "unknown" : last.getMessage());
        status.set("ERROR");
        ctx.onStatus("ERROR", last == null ? "unknown" : last.getMessage());
        if (consecutiveFailures.incrementAndGet() >= circuitBreakThreshold) {
            circuitOpenUntil = System.currentTimeMillis() + circuitBreakMs;
            log.warn("[Bridge] circuit opened for {}ms, bridgeId={}, failures={}",
                    circuitBreakMs, def.getId(), consecutiveFailures.get());
        }
    }

    /** 单次投递（Sink 驱动实现） */
    protected abstract void deliver(BridgeRule rule, PublishEvent event) throws Exception;

    @Override
    public String status() {
        return status.get();
    }

    protected static int intConfig(BridgeDefinition def, String key, int fallback, int min, int max) {
        if (def == null || def.getConfig() == null) return fallback;
        try {
            String v = def.getConfig().get(key);
            if (v == null || v.isBlank()) return fallback;
            return Math.max(min, Math.min(max, Integer.parseInt(v.trim())));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    protected static long longConfig(BridgeDefinition def, String key, long fallback, long min, long max) {
        if (def == null || def.getConfig() == null) return fallback;
        try {
            String v = def.getConfig().get(key);
            if (v == null || v.isBlank()) return fallback;
            return Math.max(min, Math.min(max, Long.parseLong(v.trim())));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    protected static String strConfig(BridgeDefinition def, String key, String fallback) {
        if (def == null || def.getConfig() == null) return fallback;
        String v = def.getConfig().get(key);
        return v == null || v.isBlank() ? fallback : v.trim();
    }
}
