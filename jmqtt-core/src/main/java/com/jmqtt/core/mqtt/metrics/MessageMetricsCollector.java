package com.jmqtt.core.mqtt.metrics;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.jmqtt.core.cluster.ClusterCacheRegistry;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.config.ConfigSync;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.model.Subscription;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import io.netty.util.HashedWheelTimer;

import javax.cache.Cache;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * 消息统计采集器：L1 本地无锁累加 + 1s 速率窗口 + 5s 增量落 COLD 区。
 *
 * <p>口径：上行只在 PUBLISH 入口计一次，下行只在最终 writeAndFlush 出口计一次；
 * 跨节点 unicast 属中间搬运，不参与计数。累计值以 Ignite EntryProcessor 原子增量写入
 * {@code jmqtt-metrics}（COLD 持久化区），跨重启保留；速率与趋势仅存内存，重启归零。
 */
@Slf4j
public final class MessageMetricsCollector {

    public static final String METRICS_CACHE = "jmqtt-metrics";
    public static final String RESET_TOPIC = "jmqtt-metrics-reset";
    public static final String DELETE_CLIENT_TOPIC = "jmqtt-metrics-delete-client";

    private static final MessageMetricsCollector INSTANCE = new MessageMetricsCollector();

    public static MessageMetricsCollector getInstance() {
        return INSTANCE;
    }

    private static final int DEFAULT_HISTORY_SECONDS = 60;
    private static final int DEFAULT_TICK_INTERVAL_SEC = 1;
    private static final int DEFAULT_FLUSH_INTERVAL_SEC = 5;
    private static final int DEFAULT_CLIENT_TTL_SEC = 300;
    private static final int DEFAULT_SUBSCRIPTION_TTL_SEC = 300;
    private static final int DEFAULT_MAX_TRACKED_CLIENTS = 50_000;
    private static final int DEFAULT_MAX_TRACKED_SUBSCRIPTIONS = 100_000;

    private final HashedWheelTimer timer = new HashedWheelTimer(
            r -> Thread.ofVirtual().name("jmqtt-metrics-tick").unstarted(r), 100, TimeUnit.MILLISECONDS);
    private final ExecutorService flushExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean flushInFlight = new AtomicBoolean(false);
    private final AtomicBoolean capacityWarned = new AtomicBoolean(false);

    private final AtomicInteger cursor = new AtomicInteger(0);
    private final AtomicReferenceArray<MetricsCounterSnapshot> nodeRing =
            new AtomicReferenceArray<>(DEFAULT_HISTORY_SECONDS);

    private final TrackedCounter nodeCounter = new TrackedCounter();
    private final ConcurrentHashMap<String, TrackedCounter> clients = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, TrackedCounter> subscriptions = new ConcurrentHashMap<>();
    /** 已删除客户端/订阅的计数器墓碑：拦截在途异步 flush 回写，写完即移除，不影响重连后的新计数器 */
    private final Set<TrackedCounter> deletedCounters = ConcurrentHashMap.newKeySet();

    private volatile long lastTickNanos = System.nanoTime();
    private volatile long lastFlushNanos = System.nanoTime();
    private int tickSequence = 0;

    private MessageMetricsCollector() {
        for (int i = 0; i < DEFAULT_HISTORY_SECONDS; i++) {
            nodeRing.set(i, new MetricsCounterSnapshot());
        }
    }

    private static final class TrackedCounter {
        volatile MetricsCounter counter = new MetricsCounter();
        volatile MetricsCounterSnapshot lastTick = new MetricsCounterSnapshot();
        volatile MetricsCounterSnapshot lastFlush = new MetricsCounterSnapshot();
        volatile MetricsCounterSnapshot currentRate = new MetricsCounterSnapshot();
        volatile long lastActiveNanos = System.nanoTime();
    }

    private record FlushItem(String key, TrackedCounter tracked, MetricsCounterSnapshot delta,
                             MetricsCounterSnapshot snapshot, MetricsCounterSnapshot rate) {
    }

    // -------------------------------------------------------------------------
    // 热路径埋点
    // -------------------------------------------------------------------------

    private static boolean enabled() {
        try {
            BrokerConfig.MetricsConfig cfg = metricsConfig();
            return cfg == null || cfg.isEnabled();
        } catch (Exception e) {
            return false;
        }
    }

    private static BrokerConfig.MetricsConfig metricsConfig() {
        if (JmqttContext.getJmqttConfig() == null || JmqttContext.getJmqttConfig().getBroker() == null) {
            return null;
        }
        return JmqttContext.getJmqttConfig().getBroker().getMetrics();
    }

    public static String subscriptionKey(String clientId, String topic) {
        return clientId + ":" + topic;
    }

    public void recordInbound(String clientId, int qos, long bytes) {
        if (!enabled() || clientId == null) {
            return;
        }
        nodeCounter.counter.addInbound(qos, bytes);
        nodeCounter.lastActiveNanos = System.nanoTime();
        TrackedCounter c = clientCounter(clientId);
        if (c != null) {
            c.counter.addInbound(qos, bytes);
            c.lastActiveNanos = System.nanoTime();
        }
    }

    public void recordDupInbound(String clientId, long bytes) {
        if (!enabled() || clientId == null) {
            return;
        }
        nodeCounter.counter.addDupInbound(bytes);
        nodeCounter.lastActiveNanos = System.nanoTime();
        TrackedCounter c = clientCounter(clientId);
        if (c != null) {
            c.counter.addDupInbound(bytes);
            c.lastActiveNanos = System.nanoTime();
        }
    }

    public void recordOutbound(String clientId, String topic, int qos, long bytes) {
        if (!enabled() || clientId == null || topic == null) {
            return;
        }
        nodeCounter.counter.addOutbound(qos, bytes);
        nodeCounter.lastActiveNanos = System.nanoTime();
        TrackedCounter c = clientCounter(clientId);
        if (c != null) {
            c.counter.addOutbound(qos, bytes);
            c.lastActiveNanos = System.nanoTime();
        }
        TrackedCounter s = subscriptionCounter(clientId, topic);
        if (s != null) {
            s.counter.addOutbound(qos, bytes);
            s.lastActiveNanos = System.nanoTime();
        }
    }

    public void recordOfflineEnqueued(String clientId) {
        if (!enabled() || clientId == null) {
            return;
        }
        nodeCounter.counter.addOfflineEnqueued();
        nodeCounter.lastActiveNanos = System.nanoTime();
        TrackedCounter c = clientCounter(clientId);
        if (c != null) {
            c.counter.addOfflineEnqueued();
            c.lastActiveNanos = System.nanoTime();
        }
    }

    public void recordResend(String clientId, long bytes) {
        if (!enabled() || clientId == null) {
            return;
        }
        nodeCounter.counter.addResend(bytes);
        nodeCounter.lastActiveNanos = System.nanoTime();
        TrackedCounter c = clientCounter(clientId);
        if (c != null) {
            c.counter.addResend(bytes);
            c.lastActiveNanos = System.nanoTime();
        }
    }

    private TrackedCounter clientCounter(String clientId) {
        int max = defaultInt(() -> metricsConfig().getMaxTrackedClients(), DEFAULT_MAX_TRACKED_CLIENTS);
        TrackedCounter c = clients.get(clientId);
        if (c != null) {
            return c;
        }
        if (clients.size() >= max || clients.size() >= DEFAULT_MAX_TRACKED_CLIENTS) {
            if (capacityWarned.compareAndSet(false, true)) {
                log.warn("[Metrics] tracked clients reached soft limit {}, node-level metrics still active", max);
            }
            return null;
        }
        TrackedCounter created = new TrackedCounter();
        TrackedCounter prev = clients.putIfAbsent(clientId, created);
        return prev != null ? prev : created;
    }

    private TrackedCounter subscriptionCounter(String clientId, String topic) {
        int max = defaultInt(() -> metricsConfig().getMaxTrackedSubscriptions(), DEFAULT_MAX_TRACKED_SUBSCRIPTIONS);
        String key = subscriptionKey(clientId, topic);
        TrackedCounter s = subscriptions.get(key);
        if (s != null) {
            return s;
        }
        if (subscriptions.size() >= max || subscriptions.size() >= DEFAULT_MAX_TRACKED_SUBSCRIPTIONS) {
            if (capacityWarned.compareAndSet(false, true)) {
                log.warn("[Metrics] tracked subscriptions reached soft limit {}, node-level metrics still active", max);
            }
            return null;
        }
        TrackedCounter created = new TrackedCounter();
        TrackedCounter prev = subscriptions.putIfAbsent(key, created);
        return prev != null ? prev : created;
    }

    // -------------------------------------------------------------------------
    // 生命周期：1s tick 算速率，按 flushIntervalSec 增量落盘
    // -------------------------------------------------------------------------

    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        try {
            ConfigSync.refreshLocalConfig();
        } catch (Exception e) {
            log.warn("[Metrics] refresh local config failed", e);
        }
        loadBaseline();
        registerResetListener();
        registerDeleteClientListener();
        scheduleNextTick();
        log.info("[Metrics] collector started, persist={}", isPersistEnabled());
    }

    /**
     * 启动时以本节点 COLD 区持久化累计作为内存累加器基线。
     *
     * <p>否则重启后内存累计从 0 开始，查询端用内存实时快照替代持久化快照时会抹掉本节点历史累计，
     * 导致客户端/节点详情在重启后数值骤降、与订阅维度和集群累计不自洽。
     * 基线同时写入 lastTick/lastFlush，保证增量 flush 只写重启后的新增量，不重复累加历史。
     */
    private void loadBaseline() {
        String brokerId = JmqttCluster.getLocalBrokerId();
        if (brokerId == null || !isPersistEnabled()) {
            return;
        }
        List<Cache.Entry<String, MetricsCounterSnapshot>> entries = scanPersisted();
        if (entries.isEmpty()) {
            return;
        }
        String nodeKey = "node:" + brokerId;
        String clientPrefix = "client:" + brokerId + ":";
        String subPrefix = "sub:" + brokerId + ":";
        int maxClients = defaultInt(() -> metricsConfig().getMaxTrackedClients(), DEFAULT_MAX_TRACKED_CLIENTS);
        int maxSubs = defaultInt(() -> metricsConfig().getMaxTrackedSubscriptions(), DEFAULT_MAX_TRACKED_SUBSCRIPTIONS);
        List<Cache.Entry<String, MetricsCounterSnapshot>> clientEntries = new ArrayList<>();
        List<Cache.Entry<String, MetricsCounterSnapshot>> subEntries = new ArrayList<>();
        for (Cache.Entry<String, MetricsCounterSnapshot> e : entries) {
            MetricsCounterSnapshot snap = e.getValue();
            if (snap == null) {
                continue;
            }
            String key = e.getKey();
            if (key.equals(nodeKey)) {
                applyBaseline(nodeCounter, snap);
            } else if (key.startsWith(clientPrefix)) {
                clientEntries.add(e);
            } else if (key.startsWith(subPrefix)) {
                subEntries.add(e);
            }
        }
        Comparator<Cache.Entry<String, MetricsCounterSnapshot>> byVolume =
                Comparator.comparingLong((Cache.Entry<String, MetricsCounterSnapshot> e) ->
                        e.getValue().getTotalMessages()).reversed();
        clientEntries.sort(byVolume);
        subEntries.sort(byVolume);
        int loadedClients = Math.min(clientEntries.size(), maxClients);
        int loadedSubs = Math.min(subEntries.size(), maxSubs);
        for (int i = 0; i < loadedClients; i++) {
            Cache.Entry<String, MetricsCounterSnapshot> e = clientEntries.get(i);
            String clientId = e.getKey().substring(clientPrefix.length());
            applyBaseline(clients.computeIfAbsent(clientId, k -> new TrackedCounter()), e.getValue());
        }
        for (int i = 0; i < loadedSubs; i++) {
            Cache.Entry<String, MetricsCounterSnapshot> e = subEntries.get(i);
            String subKey = e.getKey().substring(subPrefix.length());
            applyBaseline(subscriptions.computeIfAbsent(subKey, k -> new TrackedCounter()), e.getValue());
        }
        log.info("[Metrics] baseline loaded from COLD, clients={}, subscriptions={}", loadedClients, loadedSubs);
    }

    private static void applyBaseline(TrackedCounter c, MetricsCounterSnapshot snap) {
        MetricsCounterSnapshot base = new MetricsCounterSnapshot();
        base.addAll(snap);
        c.counter.seed(base);
        c.lastTick = base;
        c.lastFlush = base;
        c.currentRate = new MetricsCounterSnapshot();
        c.lastActiveNanos = System.nanoTime();
    }

    private void scheduleNextTick() {
        if (!started.get()) {
            return;
        }
        int interval = Math.max(1, defaultInt(() -> metricsConfig().getTickIntervalSec(), DEFAULT_TICK_INTERVAL_SEC));
        try {
            timer.newTimeout(t -> {
                if (!started.get()) {
                    return;
                }
                try {
                    tick();
                } catch (Exception e) {
                    log.warn("[Metrics] tick failed", e);
                } finally {
                    scheduleNextTick();
                }
            }, interval, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.warn("[Metrics] schedule tick failed", e);
        }
    }

    private void tick() {
        long now = System.nanoTime();
        double elapsedSec = Math.max(0.2, (now - lastTickNanos) / 1_000_000_000.0);
        lastTickNanos = now;

        MetricsCounterSnapshot nodeSnap = nodeCounter.counter.snapshot();
        MetricsCounterSnapshot nodeDelta = normalize(nodeSnap.diff(nodeCounter.lastTick), elapsedSec);
        nodeCounter.lastTick = nodeSnap;
        nodeCounter.currentRate = nodeDelta;
        int pos = Math.floorMod(cursor.getAndIncrement(), DEFAULT_HISTORY_SECONDS);
        nodeRing.set(pos, nodeDelta);
        publishNodeTrend();

        updateRate(clients, elapsedSec, defaultInt(() -> metricsConfig().getClientTtlSec(), DEFAULT_CLIENT_TTL_SEC)
                * 1_000_000_000L, now);
        updateRate(subscriptions, elapsedSec, defaultInt(() -> metricsConfig().getSubscriptionTtlSec(),
                DEFAULT_SUBSCRIPTION_TTL_SEC) * 1_000_000_000L, now);

        tickSequence++;
        int flushInterval = Math.max(1, defaultInt(() -> metricsConfig().getFlushIntervalSec(), DEFAULT_FLUSH_INTERVAL_SEC));
        if (isPersistEnabled() && (tickSequence % flushInterval == 0
                || (now - lastFlushNanos) / 1_000_000_000L >= flushInterval)) {
            lastFlushNanos = now;
            flushAll();
        }
    }

    private void updateRate(ConcurrentHashMap<String, TrackedCounter> map, double elapsedSec,
                            long ttlNanos, long now) {
        for (var e : map.entrySet()) {
            TrackedCounter c = e.getValue();
            MetricsCounterSnapshot snap = c.counter.snapshot();
            c.currentRate = normalize(snap.diff(c.lastTick), elapsedSec);
            c.lastTick = snap;
            if (now - c.lastActiveNanos > ttlNanos) {
                // 淘汰前先把未落盘的累计增量冲刷出去，避免 TTL 清理导致累计丢失
                MetricsCounterSnapshot pending = snap.diff(c.lastFlush);
                if (!pending.isZero() && isPersistEnabled()) {
                    submitFlush(List.of(new FlushItem(e.getKey(), c, pending, snap, c.currentRate)));
                }
                map.remove(e.getKey(), c);
            }
        }
    }

    private static MetricsCounterSnapshot normalize(MetricsCounterSnapshot delta, double elapsedSec) {
        if (elapsedSec == 1.0 || delta.isZero()) {
            return delta;
        }
        MetricsCounterSnapshot rate = new MetricsCounterSnapshot();
        rate.setInboundMessages(Math.round(delta.getInboundMessages() / elapsedSec));
        rate.setInboundBytes(Math.round(delta.getInboundBytes() / elapsedSec));
        rate.setInboundQos0Messages(Math.round(delta.getInboundQos0Messages() / elapsedSec));
        rate.setInboundQos1Messages(Math.round(delta.getInboundQos1Messages() / elapsedSec));
        rate.setInboundQos2Messages(Math.round(delta.getInboundQos2Messages() / elapsedSec));
        rate.setOutboundMessages(Math.round(delta.getOutboundMessages() / elapsedSec));
        rate.setOutboundBytes(Math.round(delta.getOutboundBytes() / elapsedSec));
        rate.setOutboundQos0Messages(Math.round(delta.getOutboundQos0Messages() / elapsedSec));
        rate.setOutboundQos1Messages(Math.round(delta.getOutboundQos1Messages() / elapsedSec));
        rate.setOutboundQos2Messages(Math.round(delta.getOutboundQos2Messages() / elapsedSec));
        rate.setDupInboundMessages(Math.round(delta.getDupInboundMessages() / elapsedSec));
        rate.setDupInboundBytes(Math.round(delta.getDupInboundBytes() / elapsedSec));
        rate.setOfflineEnqueued(Math.round(delta.getOfflineEnqueued() / elapsedSec));
        rate.setResendMessages(Math.round(delta.getResendMessages() / elapsedSec));
        rate.setResendBytes(Math.round(delta.getResendBytes() / elapsedSec));
        return rate;
    }

    private void flushAll() {
        String brokerId = JmqttCluster.getLocalBrokerId();
        if (brokerId == null) {
            return;
        }
        List<FlushItem> items = new ArrayList<>();
        collectFlush(items, "node:" + brokerId, nodeCounter);
        clients.forEach((clientId, c) -> collectFlush(items, "client:" + brokerId + ":" + clientId, c));
        subscriptions.forEach((key, c) -> collectFlush(items, "sub:" + brokerId + ":" + key, c));
        if (!items.isEmpty()) {
            submitFlush(items);
        }
    }

    private static void collectFlush(List<FlushItem> items, String key, TrackedCounter c) {
        MetricsCounterSnapshot snap = c.counter.snapshot();
        MetricsCounterSnapshot delta = snap.diff(c.lastFlush);
        if (!delta.isZero()) {
            items.add(new FlushItem(key, c, delta, snap, c.currentRate));
        }
    }

    private void submitFlush(List<FlushItem> items) {
        if (!flushInFlight.compareAndSet(false, true)) {
            return;
        }
        try {
            flushExecutor.submit(() -> {
                try {
                    IgniteCache<String, MetricsCounterSnapshot> cache = metricsCache();
                    if (cache == null) {
                        return;
                    }
                    for (FlushItem item : items) {
                        try {
                            if (deletedCounters.remove(item.tracked())) {
                                // 该客户端统计已被删除，禁止在途 flush 把旧累计写回 COLD
                                continue;
                            }
                            cache.invoke(item.key(), new MetricsAccumulateProcessor(item.delta()), item.rate());
                            item.tracked().lastFlush = item.snapshot();
                        } catch (Exception e) {
                            log.warn("[Metrics] flush failed, key={}", item.key(), e);
                        }
                    }
                } finally {
                    flushInFlight.set(false);
                }
            });
        } catch (RejectedExecutionException e) {
            flushInFlight.set(false);
            log.debug("[Metrics] flush rejected during shutdown");
        }
    }

    private static IgniteCache<String, MetricsCounterSnapshot> metricsCache() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return null;
        }
        try {
            IgniteCache<String, MetricsCounterSnapshot> cache = ClusterCacheRegistry.getMetricsCache();
            return cache != null ? cache : ignite.getOrCreateCache(ClusterCacheRegistry.metricsCacheConfig());
        } catch (Exception e) {
            log.debug("[Metrics] get metrics cache failed", e);
            return null;
        }
    }

    private static IgniteCache<String, MetricsTrendSnapshot> trendCache() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return null;
        }
        try {
            IgniteCache<String, MetricsTrendSnapshot> cache = ClusterCacheRegistry.getMetricsTrendCache();
            return cache != null ? cache : ignite.getOrCreateCache(ClusterCacheRegistry.metricsTrendCacheConfig());
        } catch (Exception e) {
            log.debug("[Metrics] get trend cache failed", e);
            return null;
        }
    }

    private void publishNodeTrend() {
        String brokerId = JmqttCluster.getLocalBrokerId();
        IgniteCache<String, MetricsTrendSnapshot> cache = trendCache();
        if (brokerId == null || cache == null) {
            return;
        }
        try {
            MetricsTrendSnapshot trend = new MetricsTrendSnapshot();
            trend.setBrokerId(brokerId);
            trend.setPoints(nodeTrend());
            cache.put("node:" + brokerId, trend);
        } catch (Exception e) {
            log.debug("[Metrics] publish node trend failed", e);
        }
    }

    public List<MetricsTrendSnapshot> scanTrends() {
        IgniteCache<String, MetricsTrendSnapshot> cache = trendCache();
        if (cache == null) {
            return List.of();
        }
        List<MetricsTrendSnapshot> result = new ArrayList<>();
        try (QueryCursor<Cache.Entry<String, MetricsTrendSnapshot>> cur =
                     cache.query(new ScanQuery<String, MetricsTrendSnapshot>())) {
            for (Cache.Entry<String, MetricsTrendSnapshot> e : cur) {
                result.add(e.getValue());
            }
        } catch (Exception e) {
            log.debug("[Metrics] scan node trends failed", e);
        }
        return result;
    }

    private static boolean isPersistEnabled() {
        BrokerConfig.MetricsConfig cfg = metricsConfig();
        return cfg != null && cfg.isPersist();
    }

    private static int defaultInt(java.util.function.Supplier<Integer> supplier, int fallback) {
        try {
            Integer v = supplier.get();
            return v == null || v <= 0 ? fallback : v;
        } catch (Exception e) {
            return fallback;
        }
    }

    /** 关闭前做一次最终同步 flush，保证最后一个周期累计不丢。必须在 JmqttCluster.shutdown() 之前调用。 */
    public void shutdown() {
        if (!started.get()) {
            return;
        }
        started.set(false);
        timer.stop();
        flushNowSync();
        flushExecutor.shutdown();
        try {
            if (!flushExecutor.awaitTermination(3, TimeUnit.SECONDS)) {
                flushExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            flushExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("[Metrics] collector stopped");
    }

    private void flushNowSync() {
        if (!isPersistEnabled()) {
            return;
        }
        String brokerId = JmqttCluster.getLocalBrokerId();
        IgniteCache<String, MetricsCounterSnapshot> cache = metricsCache();
        if (brokerId == null || cache == null) {
            return;
        }
        List<FlushItem> items = new ArrayList<>();
        collectFlush(items, "node:" + brokerId, nodeCounter);
        clients.forEach((clientId, c) -> collectFlush(items, "client:" + brokerId + ":" + clientId, c));
        subscriptions.forEach((key, c) -> collectFlush(items, "sub:" + brokerId + ":" + key, c));
        for (FlushItem item : items) {
            try {
                if (deletedCounters.remove(item.tracked())) {
                    continue;
                }
                cache.invoke(item.key(), new MetricsAccumulateProcessor(item.delta()), item.rate());
                item.tracked().lastFlush = item.snapshot();
            } catch (Exception e) {
                log.warn("[Metrics] final flush failed, key={}", item.key(), e);
            }
        }
    }

    // -------------------------------------------------------------------------
    // 查询接口
    // -------------------------------------------------------------------------

    public MetricsCounterSnapshot nodeTotal() {
        return nodeCounter.counter.snapshot();
    }

    public MetricsCounterSnapshot nodeRate() {
        return nodeCounter.currentRate;
    }

    /** 返回按时间从旧到新排列的最近 60 个 1s 速率槽位。 */
    public List<MetricsCounterSnapshot> nodeTrend() {
        List<MetricsCounterSnapshot> result = new ArrayList<>(DEFAULT_HISTORY_SECONDS);
        int head = cursor.get();
        for (int i = DEFAULT_HISTORY_SECONDS - 1; i >= 0; i--) {
            int idx = Math.floorMod(head - 1 - i, DEFAULT_HISTORY_SECONDS);
            result.add(nodeRing.get(idx));
        }
        return result;
    }

    public MetricsCounterSnapshot clientTotal(String clientId) {
        TrackedCounter c = clients.get(clientId);
        return c == null ? new MetricsCounterSnapshot() : c.counter.snapshot();
    }

    public MetricsCounterSnapshot clientRate(String clientId) {
        TrackedCounter c = clients.get(clientId);
        return c == null ? new MetricsCounterSnapshot() : c.currentRate;
    }

    /** 本节点客户端实时累计 + 1s 速率快照；客户端未在内存追踪时返回 null（此时应回退到持久化快照）。 */
    public MetricsCounterSnapshot localClientSnapshot(String clientId) {
        TrackedCounter c = clients.get(clientId);
        return c == null ? null : c.counter.snapshot().withRates(c.currentRate);
    }

    public MetricsCounterSnapshot subscriptionTotal(String clientId, String topic) {
        TrackedCounter s = subscriptions.get(subscriptionKey(clientId, topic));
        return s == null ? new MetricsCounterSnapshot() : s.counter.snapshot();
    }

    public MetricsCounterSnapshot subscriptionRate(String clientId, String topic) {
        TrackedCounter s = subscriptions.get(subscriptionKey(clientId, topic));
        return s == null ? new MetricsCounterSnapshot() : s.currentRate;
    }

    /** 集群扫描：读取全部持久化快照，调用方按前缀聚合。 */
    public List<Cache.Entry<String, MetricsCounterSnapshot>> scanPersisted() {
        IgniteCache<String, MetricsCounterSnapshot> cache = metricsCache();
        if (cache == null) {
            return List.of();
        }
        List<Cache.Entry<String, MetricsCounterSnapshot>> result = new ArrayList<>();
        try (QueryCursor<Cache.Entry<String, MetricsCounterSnapshot>> cur =
                     cache.query(new ScanQuery<String, MetricsCounterSnapshot>())) {
            for (Cache.Entry<String, MetricsCounterSnapshot> e : cur) {
                result.add(e);
            }
        } catch (Exception e) {
            log.warn("[Metrics] scan persisted snapshots failed", e);
        }
        return result;
    }

    public void resetLocalMemory() {
        nodeCounter.counter = new MetricsCounter();
        nodeCounter.lastTick = new MetricsCounterSnapshot();
        nodeCounter.lastFlush = new MetricsCounterSnapshot();
        nodeCounter.currentRate = new MetricsCounterSnapshot();
        clients.forEach((k, c) -> {
            c.lastFlush = new MetricsCounterSnapshot();
            c.lastTick = new MetricsCounterSnapshot();
            c.currentRate = new MetricsCounterSnapshot();
        });
        subscriptions.forEach((k, c) -> {
            c.lastFlush = new MetricsCounterSnapshot();
            c.lastTick = new MetricsCounterSnapshot();
            c.currentRate = new MetricsCounterSnapshot();
        });
        for (int i = 0; i < DEFAULT_HISTORY_SECONDS; i++) {
            nodeRing.set(i, new MetricsCounterSnapshot());
        }
    }

    /** 仅重置本节点累计：先删持久化 key，再清内存，避免重启后旧累计复活。 */
    public void resetLocal() {
        String brokerId = JmqttCluster.getLocalBrokerId();
        IgniteCache<String, MetricsCounterSnapshot> cache = metricsCache();
        if (brokerId != null && cache != null) {
            try {
                for (Cache.Entry<String, MetricsCounterSnapshot> e : scanPersisted()) {
                    String key = e.getKey();
                    if (key.equals("node:" + brokerId) || key.startsWith("client:" + brokerId + ":")
                            || key.startsWith("sub:" + brokerId + ":")) {
                        cache.remove(key);
                    }
                }
            } catch (Exception e) {
                log.warn("[Metrics] reset local persisted keys failed", e);
            }
        }
        resetLocalMemory();
    }

    /** 重置全集群累计：清 Ignite 缓存 + 广播各节点清内存。 */
    public void resetCluster() {
        IgniteCache<String, MetricsCounterSnapshot> cache = metricsCache();
        if (cache != null) {
            try {
                cache.clear();
            } catch (Exception e) {
                log.warn("[Metrics] clear metrics cache failed", e);
            }
        }
        resetLocalMemory();
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite != null) {
            try {
                ignite.message().send(RESET_TOPIC, "reset");
            } catch (Exception e) {
                log.warn("[Metrics] broadcast metrics reset failed", e);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void registerResetListener() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }
        try {
            ignite.message().localListen(RESET_TOPIC, (node, msg) -> {
                resetLocalMemory();
                return true;
            });
        } catch (Exception e) {
            log.warn("[Metrics] register reset listener failed", e);
        }
    }

    // -------------------------------------------------------------------------
    // 删除客户端时同步清理统计
    // -------------------------------------------------------------------------

    /**
     * 删除指定客户端的消息与流量统计（客户端维度 + 订阅维度），跨所有节点清除内存与 COLD 持久化快照。
     * 节点/集群累计保留，代表 broker 实际吞吐的历史统计，不因会话删除而回改。
     */
    public static void deleteClientMetrics(String clientId) {
        if (StrUtil.isBlank(clientId)) {
            return;
        }
        MessageMetricsCollector collector = INSTANCE;
        Set<String> topics = collector.collectTopics(clientId);
        collector.removeLocalClientMetrics(clientId, topics);
        collector.removePersistedClientMetrics(clientId);
        collector.broadcastDeleteClient(clientId, topics);
        log.info("[Metrics] deleted client metrics, clientId={}, topics={}", clientId, topics.size());
    }

    /** 从 jmqtt-metrics key 解析 clientId；node: 前缀返回 null */
    private static String extractClientId(String key) {
        if (key == null) {
            return null;
        }
        if (key.startsWith("client:")) {
            int idx = key.indexOf(':', "client:".length());
            return idx < 0 ? null : key.substring(idx + 1);
        }
        if (key.startsWith("sub:")) {
            int idx = key.indexOf(':', "sub:".length());
            if (idx < 0) {
                return null;
            }
            String rest = key.substring(idx + 1);
            int sep = rest.indexOf(':');
            return sep < 0 ? null : rest.substring(0, sep);
        }
        return null;
    }

    private Set<String> collectTopics(String clientId) {
        try {
            Set<Subscription> subs = JmqttCluster.getSubscriptionsOfClient(clientId);
            if (subs == null) {
                return Set.of();
            }
            Set<String> topics = new HashSet<>();
            for (Subscription s : subs) {
                if (s != null && s.getTopic() != null) {
                    topics.add(s.getTopic());
                }
            }
            return topics;
        } catch (Exception e) {
            log.debug("[Metrics] collect subscription topics failed, clientId={}", clientId, e);
            return Set.of();
        }
    }

    private void removeLocalClientMetrics(String clientId, Collection<String> topics) {
        if (StrUtil.isBlank(clientId)) {
            return;
        }
        TrackedCounter removed = clients.get(clientId);
        if (removed != null) {
            deletedCounters.add(removed);
            clients.remove(clientId, removed);
        }
        if (topics != null && !topics.isEmpty()) {
            for (String topic : topics) {
                String key = subscriptionKey(clientId, topic);
                TrackedCounter sub = subscriptions.get(key);
                if (sub != null) {
                    deletedCounters.add(sub);
                    subscriptions.remove(key, sub);
                }
            }
        } else {
            // topic 列表未知时按 clientId 前缀兜底清理（仅在订阅缓存已提前删除时触发）
            subscriptions.forEach((key, c) -> {
                if (key.startsWith(clientId + ":")) {
                    deletedCounters.add(c);
                    subscriptions.remove(key, c);
                }
            });
        }
    }

    private void removePersistedClientMetrics(String clientId) {
        IgniteCache<String, MetricsCounterSnapshot> cache = metricsCache();
        if (cache == null) {
            return;
        }
        for (Cache.Entry<String, MetricsCounterSnapshot> e : scanPersisted()) {
            if (!clientId.equals(extractClientId(e.getKey()))) {
                continue;
            }
            try {
                cache.remove(e.getKey());
            } catch (Exception ex) {
                log.warn("[Metrics] remove persisted client metrics failed, key={}", e.getKey(), ex);
            }
        }
    }

    private void broadcastDeleteClient(String clientId, Set<String> topics) {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }
        try {
            JSONObject payload = new JSONObject();
            payload.set("clientId", clientId);
            payload.set("topics", new ArrayList<>(topics));
            ignite.message().send(DELETE_CLIENT_TOPIC, JSONUtil.toJsonStr(payload));
        } catch (Exception e) {
            log.warn("[Metrics] broadcast delete client metrics failed, clientId={}", clientId, e);
        }
    }

    @SuppressWarnings("unchecked")
    private void registerDeleteClientListener() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }
        try {
            ignite.message().localListen(DELETE_CLIENT_TOPIC, (node, msg) -> {
                try {
                    if (msg instanceof String json) {
                        JSONObject payload = JSONUtil.parseObj(json);
                        String clientId = payload.getStr("clientId");
                        List<String> topics = payload.containsKey("topics")
                                ? payload.getJSONArray("topics").toList(String.class)
                                : List.of();
                        removeLocalClientMetrics(clientId, topics);
                    }
                } catch (Exception e) {
                    log.warn("[Metrics] handle delete client metrics message failed", e);
                }
                return true;
            });
        } catch (Exception e) {
            log.warn("[Metrics] register delete client metrics listener failed", e);
        }
    }
}
