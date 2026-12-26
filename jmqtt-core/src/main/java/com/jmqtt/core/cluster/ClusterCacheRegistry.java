package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.metrics.MetricsCounterSnapshot;
import com.jmqtt.core.mqtt.metrics.MetricsTrendSnapshot;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.timer.ScheduleTask;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.configuration.CacheConfiguration;

import java.util.List;
import java.util.Set;

/**
 * Ignite 缓存定义与持有。
 *
 * <p>集中管理 10 个缓存的名字常量、CacheConfiguration 工厂与实例引用。
 * 从 JmqttCluster 拆出时配置原样保留（REPLICATED/PARTITIONED、region、backups、rebalance 模式均为踩坑后调定的值）。
 */
@Slf4j
public final class ClusterCacheRegistry {

    public static final String SUBSCRIPTION_CACHE = "jmqtt-subscription";

    private static final String SESSION_CACHE = "jmqtt-session";
    private static final String SUBSCRIPTION_INDEX_CACHE = "jmqtt-subscription-index";
    private static final String SUBSCRIPTION_BROKER_INDEX_CACHE = "jmqtt-subscription-broker-index";
    private static final String RETAIN_CACHE = "jmqtt-retain";
    private static final String WILL_CACHE = "jmqtt-will";
    private static final String OFFLINE_MSG_CACHE = "jmqtt-offline-msg";
    private static final String SCHEDULE_TASK_CACHE = "jmqtt-schedule-task";
    public static final String METRICS_CACHE = "jmqtt-metrics";
    public static final String METRICS_TREND_CACHE = "jmqtt-metrics-trend";

    @Getter private static IgniteCache<String, MetricsTrendSnapshot> metricsTrendCache;
    @Getter private static IgniteCache<String, MetricsCounterSnapshot> metricsCache;
    @Getter private static IgniteCache<String, SessionState> sessionCache;
    @Getter private static IgniteCache<String, Subscription> subscriptionCache;
    @Getter private static IgniteCache<String, Set<String>> subscriptionIndexCache;
    @Getter private static IgniteCache<String, Set<String>> subscriptionBrokerIndexCache;
    @Getter private static IgniteCache<String, Message> retainCache;
    @Getter private static IgniteCache<String, Message> willCache;
    @Getter private static IgniteCache<String, List<Message>> offlineMsgCache;
    @Getter private static IgniteCache<String, ScheduleTask> scheduleTaskCache;

    private ClusterCacheRegistry() {
    }

    /** 按固定顺序创建/获取全部缓存，赋值顺序与 JmqttCluster.start() 原逻辑一致。 */
    public static void init(Ignite cluster) {
        sessionCache = createCache(cluster, sessionCacheConfig());
        subscriptionCache = createCache(cluster, subscriptionCacheConfig());
        subscriptionIndexCache = createCache(cluster, subscriptionIndexCacheConfig());
        subscriptionBrokerIndexCache = createCache(cluster, subscriptionBrokerIndexCacheConfig());
        retainCache = createCache(cluster, retainCacheConfig());
        willCache = createCache(cluster, willCacheConfig());
        offlineMsgCache = createCache(cluster, offlineMsgCacheConfig());
        scheduleTaskCache = createCache(cluster, scheduleTaskCacheConfig());
        metricsCache = createCache(cluster, metricsCacheConfig());
        metricsTrendCache = createCache(cluster, metricsTrendCacheConfig());
    }

    /** 新建缓存时开启 Ignite 统计，供集群管理页缓存监控区展示命中率与读写次数。 */
    private static <K, V> IgniteCache<K, V> createCache(Ignite cluster, CacheConfiguration<K, V> cfg) {
        cfg.setStatisticsEnabled(true);
        return cluster.getOrCreateCache(cfg);
    }

    private static CacheConfiguration<String, SessionState> sessionCacheConfig() {
        CacheConfiguration<String, SessionState> c = new CacheConfiguration<>(SESSION_CACHE);
        // PARTITIONED + backups=1：会话以 clientId 主键读写为主，REPLICATED 会随节点数线性放大
        // HOT 区内存与写放大；分区后 ScanQuery 仍跨分区遍历全量，控制台列表/节点离开清理不受影响。
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.HOT.getName());
        return c;
    }

    private static CacheConfiguration<String, Subscription> subscriptionCacheConfig() {
        CacheConfiguration<String, Subscription> c = new CacheConfiguration<>(SUBSCRIPTION_CACHE);
        // PARTITIONED + backups=1：避免订阅全量副本随节点数线性放大内存与写放大。
        // 订阅树同步不依赖本地全量副本：syncSubscriptionTreeFromCache() 的 ScanQuery 跨分区遍历全量，
        // CQ 是集群级订阅且 remoteFilter 用序列化 brokerId 快照过滤，均与缓存模式无关。
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.WARM.getName());
        // SYNC：启动期等待本节点负责的分区完成 rebalance 就位，减少启动后初次访问的分区迁移异常
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        return c;
    }

    private static CacheConfiguration<String, Set<String>> subscriptionIndexCacheConfig() {
        CacheConfiguration<String, Set<String>> c = new CacheConfiguration<>(SUBSCRIPTION_INDEX_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.WARM.getName());
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        return c;
    }

    private static CacheConfiguration<String, Set<String>> subscriptionBrokerIndexCacheConfig() {
        CacheConfiguration<String, Set<String>> c = new CacheConfiguration<>(SUBSCRIPTION_BROKER_INDEX_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.WARM.getName());
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        return c;
    }

    private static CacheConfiguration<String, Message> retainCacheConfig() {
        CacheConfiguration<String, Message> c = new CacheConfiguration<>(RETAIN_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.COLD.getName());
        c.setBackups(1);
        return c;
    }

    private static CacheConfiguration<String, Message> willCacheConfig() {
        CacheConfiguration<String, Message> c = new CacheConfiguration<>(WILL_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.COLD.getName());
        c.setBackups(1);
        return c;
    }

    private static CacheConfiguration<String, List<Message>> offlineMsgCacheConfig() {
        CacheConfiguration<String, List<Message>> c = new CacheConfiguration<>(OFFLINE_MSG_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.COLD.getName());
        c.setBackups(1);
        return c;
    }

    private static CacheConfiguration<String, ScheduleTask> scheduleTaskCacheConfig() {
        CacheConfiguration<String, ScheduleTask> c = new CacheConfiguration<>(SCHEDULE_TASK_CACHE);
        // PARTITIONED + backups=1：data 字段存完整 Message JSON（含 payload），
        // REPLICATED 会让每个节点都存一份全量副本并随节点数线性放大内存与写放大。
        // 调度正确性不依赖缓存模式：ownerBrokerId 是业务字段，CQ 是集群级订阅
        // （REMOVED 广播所有节点 cancelLocal，CREATED/UPDATED 按 owner 快照过滤），
        // claimOwner 走主键节点 invoke 原子 CAS，ScanQuery 天然跨分区遍历。
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL);
        c.setDataRegionName(PersistRegion.COLD.getName());
        return c;
    }

    /** 消息统计累计：COLD 持久化，PARTITIONED + backups=1 保证节点离开后累计不丢；5s 增量写入。 */
    public static CacheConfiguration<String, MetricsCounterSnapshot> metricsCacheConfig() {
        CacheConfiguration<String, MetricsCounterSnapshot> c = new CacheConfiguration<>(METRICS_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.COLD.getName());
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        return c;
    }

    /** 节点级 60s 速率趋势：VOLATILE 区，每节点 1 条，每秒更新，不持久化。 */
    public static CacheConfiguration<String, MetricsTrendSnapshot> metricsTrendCacheConfig() {
        CacheConfiguration<String, MetricsTrendSnapshot> c = new CacheConfiguration<>(METRICS_TREND_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(0);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.VOLATILE.getName());
        return c;
    }
}
