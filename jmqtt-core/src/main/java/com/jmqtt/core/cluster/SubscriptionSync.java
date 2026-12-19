package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.cache.CacheEntryEventSerializableFilter;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.lang.IgniteFuture;

import javax.cache.event.CacheEntryEvent;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 阶段 4：订阅变更的持续查询（CQ）与本地订阅树同步。
 * 从 JmqttCluster 搬入，事件处理逻辑逐字保留。
 *
 * <p>职责：启动节点从缓存全量装载订阅树 + 注册 subscriptionCache CQ，
 * 远端订阅变更事件驱动本地订阅树增删；去重窗口防重复事件误伤。
 *
 * <p>注意：remoteFilter 会被序列化到事件发生节点执行，必须用入参 selfBrokerId 的
 * 局部变量快照，不能引用类字段或 JmqttCluster.CLUSTER（远端节点返回的是远端自己的值）。
 */
@Slf4j
public final class SubscriptionSync {

    private static final ConcurrentHashMap<String, Long> subEventDedup = new ConcurrentHashMap<>();
    private static final long SUB_EVENT_DEDUP_WINDOW_MS = 1000L;

    /** 订阅变更持续查询游标，需持有引用防止查询被释放 */
    private static volatile QueryCursor<javax.cache.Cache.Entry<String, Subscription>> subQueryCursor;

    private SubscriptionSync() {
    }

    /**
     * 启动顺序：先从缓存全量装载本地订阅树，再注册 CQ。
     * 顺序不能反——先注册 CQ 会在装载期间收到重复事件，装载窗口期出现订阅树抖动。
     */
    public static void start(Ignite cluster, String selfBrokerId) {
        syncSubscriptionTreeFromCache(cluster);
        registerSubscriptionCacheListener(cluster, selfBrokerId);
    }

    public static void close() {
        if (subQueryCursor != null) {
            try {
                subQueryCursor.close();
            } catch (Exception e) {
                log.debug("close subscription query cursor failed", e);
            }
            subQueryCursor = null;
        }
    }

    private static void syncSubscriptionTreeFromCache(Ignite cluster) {
        SubscriptionMatcher matcher = getLocalMatcher();
        if (matcher == null || ClusterCacheRegistry.getSubscriptionCache() == null || cluster == null) return;
        // 后加入节点的本地副本需要从已有节点 rebalance 过来。即便缓存已配成 SYNC 模式，
        // 这里再显式触发并等待一次，消除 getOrCreateCache() 与全量扫描之间的竞态窗口。
        try {
            IgniteFuture<?> rebalanceFuture = cluster.cache(ClusterCacheRegistry.SUBSCRIPTION_CACHE).rebalance();
            rebalanceFuture.get();
        } catch (Exception ex) {
            log.warn("[JmqttCluster] Failed to rebalance subscription cache before tree sync", ex);
        }
        try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cursor = ClusterCacheRegistry.getSubscriptionCache().query(new ScanQuery<>())) {
            int count = 0;
            for (javax.cache.Cache.Entry<String, Subscription> e : cursor) {
                matcher.subscribe(e.getValue());
                count++;
            }
            log.info("[JmqttCluster] Loaded {} subscriptions from cache to local subscription tree", count);
        } catch (Exception ex) {
            log.warn("[JmqttCluster] Failed to load subscriptions from cache", ex);
        }
    }

    private static void registerSubscriptionCacheListener(Ignite cluster, String selfBrokerId) {
        if (ClusterCacheRegistry.getSubscriptionCache() == null || cluster == null) return;
        // remoteFilter 会被序列化到事件发生的节点执行，必须用可序列化的 brokerId 快照；
        // 不能调用 CLUSTER.cluster().localNode().id()——那在远端节点返回的是远端自己的 id。
        // 这里用入参 selfBrokerId 的局部变量值（String 可序列化），闭包捕获的是值而非类实例。
        final String filterBrokerId = selfBrokerId;
        ContinuousQuery<String, Subscription> q = new ContinuousQuery<>();
        q.setRemoteFilter((CacheEntryEventSerializableFilter<String, Subscription>) event -> {
            Subscription s = event.getValue() != null ? event.getValue() : event.getOldValue();
            return s == null || filterBrokerId == null || !filterBrokerId.equals(s.getBrokerId());
        });
        q.setLocalListener(events -> {
            long now = System.currentTimeMillis();
            // 先统一清理过期条目，避免放在循环内被 continue 跳过
            subEventDedup.entrySet().removeIf(e -> (now - e.getValue()) > SUB_EVENT_DEDUP_WINDOW_MS);
            for (CacheEntryEvent<? extends String, ? extends Subscription> ev : events) {
                String key = ev.getKey();
                if (key != null) {
                    Long prev = subEventDedup.put(key, now);
                    if (prev != null && (now - prev) < SUB_EVENT_DEDUP_WINDOW_MS) {
                        log.debug("[SubSync] Dedup skipped duplicate key={}", key);
                        continue;
                    }
                }

                SubscriptionMatcher matcher = getLocalMatcher();
                if (matcher == null) continue;
                Subscription sub = ev.getValue();
                javax.cache.event.EventType type = ev.getEventType();
                if (type == javax.cache.event.EventType.CREATED || type == javax.cache.event.EventType.UPDATED) {
                    if (sub != null) {
                        boolean res = matcher.subscribe(sub);
                        log.debug("[SubSync] Subscribe from remote: key={}, topic={}, result={}", key, sub.getTopic(), res);
                    }
                } else if (type == javax.cache.event.EventType.REMOVED) {
                    Subscription oldSub = ev.getOldValue();
                    if (oldSub != null) {
                        boolean res = matcher.unSubscribe(oldSub.getTopic(), oldSub.getClientId());
                        log.debug("[SubSync] Unsubscribe from remote: key={}, topic={}, result={}", key, oldSub.getTopic(), res);
                    } else if (key != null) {
                        int idx = key.indexOf(':');
                        if (idx > 0) {
                            matcher.unSubscribe(key.substring(idx + 1), key.substring(0, idx));
                        }
                    }
                }
            }
        });
        // 关键：必须调用 query() 注册查询，否则 localListener 永远不会被触发
        subQueryCursor = ClusterCacheRegistry.getSubscriptionCache().query(q);
    }

    private static SubscriptionMatcher getLocalMatcher() {
        try {
            return JmqttContext.getSubscriptionMatcher();
        } catch (Exception e) {
            return null;
        }
    }
}
