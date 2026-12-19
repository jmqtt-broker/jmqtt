package com.jmqtt.core.cluster;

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
 * <p>集中管理 8 个缓存的名字常量、CacheConfiguration 工厂与实例引用。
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
        sessionCache = cluster.getOrCreateCache(sessionCacheConfig());
        subscriptionCache = cluster.getOrCreateCache(subscriptionCacheConfig());
        subscriptionIndexCache = cluster.getOrCreateCache(subscriptionIndexCacheConfig());
        subscriptionBrokerIndexCache = cluster.getOrCreateCache(subscriptionBrokerIndexCacheConfig());
        retainCache = cluster.getOrCreateCache(retainCacheConfig());
        willCache = cluster.getOrCreateCache(willCacheConfig());
        offlineMsgCache = cluster.getOrCreateCache(offlineMsgCacheConfig());
        scheduleTaskCache = cluster.getOrCreateCache(scheduleTaskCacheConfig());
    }

    private static CacheConfiguration<String, SessionState> sessionCacheConfig() {
        CacheConfiguration<String, SessionState> c = new CacheConfiguration<>(SESSION_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-hot");
        return c;
    }

    private static CacheConfiguration<String, Subscription> subscriptionCacheConfig() {
        CacheConfiguration<String, Subscription> c = new CacheConfiguration<>(SUBSCRIPTION_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        // 订阅是会话级瞬态数据，放持久化区（jmqtt-cold）：
        // 1) 客户端断开/节点宕机后订阅应随之失效，跨重启持久化只会留下 stale 订阅；
        // 2) 持久化区（jmqtt-cold）的 REPLICATED 缓存启动时优先从节点本地磁盘恢复旧分区，
        //    后启动节点扫到的是过期数据而非当前在线节点的真实订阅，导致路由错乱。
        c.setDataRegionName("jmqtt-cold");
        // SYNC：后启动节点加入时同步完成 rebalance，getOrCreateCache 返回时本地副本已就位，
        // 紧随其后的 syncSubscriptionTreeFromCache() 全量扫描才不会读到空副本。
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        return c;
    }

    private static CacheConfiguration<String, Set<String>> subscriptionIndexCacheConfig() {
        CacheConfiguration<String, Set<String>> c = new CacheConfiguration<>(SUBSCRIPTION_INDEX_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        return c;
    }

    private static CacheConfiguration<String, Set<String>> subscriptionBrokerIndexCacheConfig() {
        CacheConfiguration<String, Set<String>> c = new CacheConfiguration<>(SUBSCRIPTION_BROKER_INDEX_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        return c;
    }

    private static CacheConfiguration<String, Message> retainCacheConfig() {
        CacheConfiguration<String, Message> c = new CacheConfiguration<>(RETAIN_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        c.setBackups(1);
        return c;
    }

    private static CacheConfiguration<String, Message> willCacheConfig() {
        CacheConfiguration<String, Message> c = new CacheConfiguration<>(WILL_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        c.setBackups(1);
        return c;
    }

    private static CacheConfiguration<String, List<Message>> offlineMsgCacheConfig() {
        CacheConfiguration<String, List<Message>> c = new CacheConfiguration<>(OFFLINE_MSG_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        c.setBackups(1);
        return c;
    }

    private static CacheConfiguration<String, ScheduleTask> scheduleTaskCacheConfig() {
        CacheConfiguration<String, ScheduleTask> c = new CacheConfiguration<>(SCHEDULE_TASK_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL);
        c.setDataRegionName("jmqtt-cold");
        return c;
    }
}
