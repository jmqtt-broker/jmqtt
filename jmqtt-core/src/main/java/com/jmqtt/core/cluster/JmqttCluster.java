package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.store.SessionState;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.mqtt.timer.ScheduleTask;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteAtomicLong;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.Ignition;
import org.apache.ignite.lang.IgniteFuture;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheEntryEventSerializableFilter;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cluster.BaselineNode;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.AddressResolver;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.DiscoveryEvent;
import org.apache.ignite.lang.IgnitePredicate;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;

import javax.cache.event.CacheEntryEvent;
import javax.cache.event.CacheEntryUpdatedListener;
import javax.cache.event.EventType;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

@Slf4j
@Getter
public class JmqttCluster {

    static final String BROADCAST_TOPIC = "jmqtt-broadcast";
    static final String KEEPER_BROADCAST_TOPIC = "jmqtt-keeper-broadcast";

    private static final String SESSION_CACHE = "jmqtt-session";
    private static final String SUBSCRIPTION_CACHE = "jmqtt-subscription";
    private static final String SUBSCRIPTION_INDEX_CACHE = "jmqtt-subscription-index";
    private static final String SUBSCRIPTION_BROKER_INDEX_CACHE = "jmqtt-subscription-broker-index";
    private static final String RETAIN_CACHE = "jmqtt-retain";
    private static final String WILL_CACHE = "jmqtt-will";
    private static final String OFFLINE_MSG_CACHE = "jmqtt-offline-msg";
    private static final String SCHEDULE_TASK_CACHE = "jmqtt-schedule-task";

    private static volatile Ignite CLUSTER;

    private static final AtomicBoolean SHUTTING_DOWN = new AtomicBoolean(false);

    private static final Map<String, ClusterNode> memberMap = new ConcurrentHashMap<>();

    @Getter
    private static IgniteCache<String, SessionState> sessionCache;

    @Getter
    private static IgniteCache<String, Subscription> subscriptionCache;

    @Getter
    private static IgniteCache<String, Set<String>> subscriptionIndexCache;

    @Getter
    private static IgniteCache<String, Set<String>> subscriptionBrokerIndexCache;

    @Getter
    private static IgniteCache<String, Message> retainCache;

    @Getter
    private static IgniteCache<String, Message> willCache;

    @Getter
    private static IgniteCache<String, List<Message>> offlineMsgCache;

    @Getter
    private static IgniteCache<String, ScheduleTask> scheduleTaskCache;

    private static final ConcurrentHashMap<String, Long> subEventDedup = new ConcurrentHashMap<>();
    private static final long SUB_EVENT_DEDUP_WINDOW_MS = 1000L;

    private static ClusterMessageDispatcher clusterMessageDispatcher;

    /** 本节点 brokerId，供 continuous query filter 排除自身产生的订阅事件 */
    private static volatile String localBrokerId;

    /** 订阅变更持续查询游标，需持有引用防止查询被释放 */
    private static QueryCursor<javax.cache.Cache.Entry<String, Subscription>> subQueryCursor;

    /** 定时任务变更持续查询游标，owner 宕机抢占后驱动新 owner 接管 */
    private static QueryCursor<javax.cache.Cache.Entry<String, ScheduleTask>> scheduleTaskQueryCursor;

    /** 集群级延迟消息并发计数，替代各节点独立的 JVM 静态计数 */
    @Getter
    private static IgniteAtomicLong delayPubCounter;

    private static void cleanDirIfExists(String dir) {
        try {
            Path p = Paths.get(dir);
            if (Files.exists(p)) {
                Files.walk(p)
                        .sorted(Comparator.reverseOrder())
                        .forEach(path -> {
                            try { Files.deleteIfExists(path); } catch (IOException ignored) {}
                        });
            }
        } catch (Exception e) {
            log.warn("[JmqttCluster] Failed to clean dir: {}", dir, e);
        }
    }

    private JmqttCluster() {
    }

    public static synchronized void start(ClusterConfig config, BrokerConfig brokerConfig) throws Exception {
        if (CLUSTER != null) {
            return;
        }
        String localBrokerId = config.getCurrentNodeName();
        JmqttCluster.localBrokerId = localBrokerId;
        createIgnite(config, brokerConfig);

        ClusterUserStore.init(CLUSTER);

        sessionCache = CLUSTER.getOrCreateCache(sessionCacheConfig());

        subscriptionCache = CLUSTER.getOrCreateCache(subscriptionCacheConfig());

        subscriptionIndexCache = CLUSTER.getOrCreateCache(subscriptionIndexCacheConfig());
        subscriptionBrokerIndexCache = CLUSTER.getOrCreateCache(subscriptionBrokerIndexCacheConfig());

        retainCache = CLUSTER.getOrCreateCache(retainCacheConfig());
        willCache = CLUSTER.getOrCreateCache(willCacheConfig());
        offlineMsgCache = CLUSTER.getOrCreateCache(offlineMsgCacheConfig());
        scheduleTaskCache = CLUSTER.getOrCreateCache(scheduleTaskCacheConfig());

        // 集群级延迟消息并发计数（替代 JVM 静态计数）
        delayPubCounter = CLUSTER.atomicLong("jmqtt-delay-pub-count", 0, true);

        syncSubscriptionTreeFromCache();
        registerSubscriptionCacheListener();
        registerScheduleTaskCacheListener();

        clusterMessageDispatcher = new ClusterMessageDispatcher(CLUSTER, localBrokerId,
                ClusterConfig.Role.keeper.equals(config.getRole()));
        clusterMessageDispatcher.start();

        CLUSTER.cluster().nodes().forEach(n -> memberMap.put(n.consistentId().toString(), n));

        CLUSTER.events().localListen(event -> {
            if (!(event instanceof DiscoveryEvent de)) {
                return true;
            }
            ClusterNode n = de.eventNode();
            if (n == null) return true;
            int type = event.type();
            if (type == org.apache.ignite.events.EventType.EVT_NODE_JOINED) {
                log.info("member {} joined to cluster.", n.consistentId());
                memberMap.put(n.consistentId().toString(), n);
            } else if (type == org.apache.ignite.events.EventType.EVT_NODE_LEFT || type == org.apache.ignite.events.EventType.EVT_NODE_FAILED) {
                String removedNodeName = n.consistentId().toString();
                log.warn("member {} left cluster, cleaning its sessions & subscriptions.", removedNodeName);
                memberMap.remove(removedNodeName);
                cleanupSessionsOfNode(removedNodeName);
                cleanupSubscriptionsOfNode(removedNodeName);
                reassignTasksOfNode(removedNodeName);
            }
            return true;
        }, org.apache.ignite.events.EventType.EVT_NODE_JOINED, org.apache.ignite.events.EventType.EVT_NODE_LEFT, org.apache.ignite.events.EventType.EVT_NODE_FAILED);

        log.info("jmqtt cluster started (Ignite), currentNodeName = {}, members = {}",
                localBrokerId, CLUSTER.cluster().nodes());
    }

    private static void createIgnite(ClusterConfig clusterCfg, BrokerConfig brokerConfig) throws Exception {
        if (CLUSTER == null) {
            boolean igniteLogEnabled = Boolean.TRUE.equals(clusterCfg.getIgniteLogEnabled());
            System.setProperty("IGNITE_QUIET", String.valueOf(!igniteLogEnabled));
            System.setProperty("java.net.preferIPv4Stack", "true");

            IgniteConfiguration cfg = new IgniteConfiguration();
            cfg.setIgniteInstanceName(clusterCfg.getCurrentNodeName());
            cfg.setConsistentId(clusterCfg.getCurrentNodeName());
            cfg.setLocalHost(clusterCfg.getLocalAddress());
            cfg.setGridLogger(igniteLogEnabled
                    ? new Slf4jIgniteLogger(JmqttCluster.class)
                    : new org.apache.ignite.logger.NullLogger());

            Map<String, Object> userAttrs = new HashMap<>();
            userAttrs.put("jmqtt.role", clusterCfg.getRole().name());
            userAttrs.put("jmqtt.brokerId", clusterCfg.getCurrentNodeName());
            cfg.setUserAttributes(userAttrs);
            cfg.setIncludeEventTypes(
                    org.apache.ignite.events.EventType.EVT_NODE_JOINED,
                    org.apache.ignite.events.EventType.EVT_NODE_LEFT,
                    org.apache.ignite.events.EventType.EVT_NODE_FAILED);

            // Docker/NAT 部署：把容器内地址翻译成宿主机可达地址，避免节点广播 172.x 内网 IP。
            AddressResolver addressResolver = clusterCfg.buildAddressResolver();
            if (addressResolver != null) {
                log.info("[JmqttCluster] AddressResolver enabled: {}:{} -> {}:{}, {}:{} -> {}:{}",
                        clusterCfg.getLocalAddress(), clusterCfg.getPort(),
                        clusterCfg.getAdvertisedAddress(), clusterCfg.getAdvertisedPort(),
                        clusterCfg.getLocalAddress(), clusterCfg.getCommunicationPort(),
                        clusterCfg.getAdvertisedAddress(), clusterCfg.getAdvertisedCommunicationPort());
            }

            TcpDiscoverySpi discovery = new TcpDiscoverySpi();
            discovery.setLocalAddress(clusterCfg.getLocalAddress());
            discovery.setLocalPort(clusterCfg.getPort());
            discovery.setLocalPortRange(clusterCfg.getLocalPortRange());
            if (addressResolver != null) {
                discovery.setAddressResolver(addressResolver);
            }
            discovery.setReconnectCount(1);
            discovery.setJoinTimeout(1_000);
            discovery.setNetworkTimeout(3_000);
            discovery.setSocketTimeout(3_000);
            discovery.setAckTimeout(500);
            discovery.setMaxAckTimeout(5_000);
            discovery.setConnectionRecoveryTimeout(3_000);
            TcpDiscoveryVmIpFinder ipFinder = new TcpDiscoveryVmIpFinder();
            ipFinder.setAddresses(clusterCfg.getSeedNodes());
            discovery.setIpFinder(ipFinder);
            cfg.setDiscoverySpi(discovery);
            cfg.setDiscoveryStartupDelay(2_000);

            TcpCommunicationSpi commSpi = new TcpCommunicationSpi();
            commSpi.setLocalAddress(clusterCfg.getLocalAddress());
            commSpi.setLocalPort(clusterCfg.getCommunicationPort());
            commSpi.setLocalPortRange(clusterCfg.getCommunicationPortRange());
            if (addressResolver != null) {
                commSpi.setAddressResolver(addressResolver);
            }
            commSpi.setConnectTimeout(3_000);
            commSpi.setTcpNoDelay(true);
            commSpi.setMessageQueueLimit(1024);
            cfg.setCommunicationSpi(commSpi);

            DataStorageConfiguration dsCfg = new DataStorageConfiguration();
            dsCfg.setDefaultDataRegionConfiguration(defaultDataRegion());
            dsCfg.setDataRegionConfigurations(
                    dataRegionCfg(brokerConfig.getIgnite().getHot()),
                    dataRegionCfg(brokerConfig.getIgnite().getWarm()),
                    dataRegionCfg(brokerConfig.getIgnite().getCold()),
                    dataRegionCfg(brokerConfig.getIgnite().getVolatile_())
            );
            String nodeDir = clusterCfg.getNodeStoragePath();
            String storagePath = nodeDir + "/db";
            String workDir = nodeDir + "/work";
            if (Boolean.TRUE.equals(clusterCfg.getCleanStorageOnStart())) {
                cleanDirIfExists(nodeDir);
                log.info("[JmqttCluster] Cleaned node data dir: {}", nodeDir);
            }
            Files.createDirectories(Paths.get(nodeDir));
            dsCfg.setStoragePath(storagePath);
            cfg.setWorkDirectory(workDir);
            cfg.setDataStorageConfiguration(dsCfg);

            CLUSTER = Ignition.start(cfg);

            try {
                if (CLUSTER.cluster().state() != org.apache.ignite.cluster.ClusterState.ACTIVE) {
                    CLUSTER.cluster().state(org.apache.ignite.cluster.ClusterState.ACTIVE);
                    log.info("[JmqttCluster] Cluster activated");
                }
                // 开启原生持久化后 Ignite 启用 baseline topology：只有 baseline 内的节点才持有分区。
                // 后加入节点若不在 baseline（auto-adjust 默认关闭）就不会分配分区，
                // retain/will/offlineMsg 等持久化分区缓存无法 rebalance 到新节点。
                // 订阅缓存已放非持久化 hot 区，不受 baseline 影响，仅靠 REPLICATED rebalance 同步。
                // 这里在激活后把所有在线 server 节点显式纳入 baseline。
                // 注意：auto-adjust 与手动 setBaselineTopology 互斥，不能同时开启，
                // 否则 setBaselineTopology 抛 BaselineAdjustForbiddenException。这里只走手动路径。
                Collection<BaselineNode> currentBaseline = CLUSTER.cluster().currentBaselineTopology();
                Set<Object> baselineIds = currentBaseline == null ? Collections.emptySet()
                        : currentBaseline.stream().map(BaselineNode::consistentId).collect(Collectors.toSet());
                Collection<ClusterNode> onlineNodes = CLUSTER.cluster().nodes();
                Set<Object> onlineIds = onlineNodes.stream().map(ClusterNode::consistentId).collect(Collectors.toSet());
                if (!baselineIds.equals(onlineIds)) {
                    // 清理 baseline 中已离线的节点（如残留的 5705），否则它持有的分区 owner 全部离开，
                    // PARTITIONED 缓存访问会抛 "all partition owners have left the grid"。
                    CLUSTER.cluster().setBaselineTopology(onlineNodes);
                }
            } catch (Exception e) {
                log.warn("[JmqttCluster] Failed to activate cluster / update baseline topology", e);
            }
        }
    }

    private static DataRegionConfiguration defaultDataRegion() {
        DataRegionConfiguration def = new DataRegionConfiguration();
        def.setName("default");
        def.setMaxSize(1024L * 1024L * 256L);
        def.setPersistenceEnabled(false);
        return def;
    }

    private static DataRegionConfiguration dataRegionCfg(BrokerConfig.IgniteRegionConfig.RegionDef def) {
        DataRegionConfiguration cfg = new DataRegionConfiguration();
        cfg.setName(def.getName());
        cfg.setMaxSize(def.getMaxSize());
        cfg.setPersistenceEnabled(def.isPersistenceEnabled());
        cfg.setEvictionThreshold(0.9);
        return cfg;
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

    public static void shutdown() {
        if (!SHUTTING_DOWN.compareAndSet(false, true)) {
            return;
        }
        if (CLUSTER != null) {
            log.info("Ignite cluster shutdown.");
            if (clusterMessageDispatcher != null) {
                clusterMessageDispatcher.stop();
            }
            if (subQueryCursor != null) {
                try {
                    subQueryCursor.close();
                } catch (Exception e) {
                    log.debug("close subscription query cursor failed", e);
                }
                subQueryCursor = null;
            }
            if (scheduleTaskQueryCursor != null) {
                try {
                    scheduleTaskQueryCursor.close();
                } catch (Exception e) {
                    log.debug("close schedule task query cursor failed", e);
                }
                scheduleTaskQueryCursor = null;
            }
            try {
                CLUSTER.close();
            } catch (Exception ignored) {
            }
            CLUSTER = null;
            memberMap.clear();
        }
    }

    public static void broadcast(ClusterMessage<?> message) {
        if (CLUSTER != null) {
            clusterMessageDispatcher.broadcast(message);
        } else {
            log.warn("broadcast message failed, cluster not initialized.");
        }
    }

    public static void unicast(String brokerId, ClusterMessage<?> message) {
        if (CLUSTER == null || clusterMessageDispatcher == null) {
            log.warn("unicast message to {} failed, cluster not initialized.", brokerId);
            return;
        }
        ClusterNode target = findNode(brokerId);
        if (target == null) {
            log.warn("unicast message to {} failed, broker not found in current topology.", brokerId);
            return;
        }
        if (clusterMessageDispatcher.unicast(target, message)) {
            return;
        }
        // 首次发送失败（常见原因：对端拓扑视图尚未收敛、拿到的 ClusterNode 已失效），
        // 重新读取当前拓扑节点再发一次；刷新后节点通常已恢复可见。
        ClusterNode refreshed = findNode(brokerId);
        if (refreshed != null && clusterMessageDispatcher.unicast(refreshed, message)) {
            return;
        }
        log.error("[ClusterMsg] unicast to {} failed after retry, message dropped.", brokerId);
    }

    public static void broadcastToKeeper(ClusterMessage<?> message) {
        if (CLUSTER != null) {
            clusterMessageDispatcher.broadcastToKeeper(message);
        } else {
            log.warn("broadcastToKeeper message failed, cluster not initialized.");
        }
    }

    public static boolean isKeeper() {
        return clusterMessageDispatcher != null && clusterMessageDispatcher.isKeeper();
    }

    public static Ignite getCluster() {
        return CLUSTER;
    }

    public static boolean isClusterEnabled() {
        return CLUSTER != null && sessionCache != null;
    }

    static ClusterNode findNode(String brokerId) {
        if (CLUSTER == null || brokerId == null) return null;
        // 不使用 memberMap 缓存：反复启停 / 事件乱序时缓存可能残留已失效的旧 ClusterNode，
        // 拿着旧 id 发送必然失败。每次从当前拓扑实时按 consistentId 匹配。
        for (ClusterNode node : CLUSTER.cluster().nodes()) {
            if (brokerId.equals(node.consistentId().toString())) {
                return node;
            }
        }
        return null;
    }

    private static void cleanupSessionsOfNode(String brokerId) {
        if (sessionCache == null || brokerId == null) {
            return;
        }
        try (QueryCursor<javax.cache.Cache.Entry<String, SessionState>> cur = sessionCache.query(new ScanQuery<>(
                (key, value) -> brokerId.equals(value.getBrokerId())
        ))) {
            List<String> toRemove = new ArrayList<>();
            for (javax.cache.Cache.Entry<String, SessionState> e : cur) {
                toRemove.add(e.getKey());
            }
            for (String k : toRemove) {
                sessionCache.remove(k);
            }
            log.info("Cleaned up {} sessions for departed node: {}", toRemove.size(), brokerId);
        } catch (Exception e) {
            log.warn("Failed to cleanup sessions for departed node: {}", brokerId, e);
        }
    }

    private static void cleanupSubscriptionsOfNode(String brokerId) {
        if (brokerId == null) {
            return;
        }
        try {
            if (subscriptionBrokerIndexCache != null) {
                Set<String> clientIds = subscriptionBrokerIndexCache.getAndRemove(brokerId);
                if (clientIds != null && !clientIds.isEmpty()) {
                    int count = 0;
                    for (String clientId : clientIds) {
                        Set<String> topics = subscriptionIndexCache != null ? subscriptionIndexCache.getAndRemove(clientId) : null;
                        if (topics != null) {
                            for (String topic : topics) {
                                if (subscriptionCache != null) {
                                    subscriptionCache.remove(subscriptionKey(clientId, topic));
                                }
                                count++;
                            }
                        }
                    }
                    log.info("Cleaned up {} subscriptions for departed node: {}", count, brokerId);
                }
            } else if (subscriptionCache != null) {
                try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cur = subscriptionCache.query(new ScanQuery<>(
                        (key, value) -> brokerId.equals(value.getBrokerId())
                ))) {
                    List<String> toRemove = new ArrayList<>();
                    for (javax.cache.Cache.Entry<String, Subscription> e : cur) {
                        toRemove.add(e.getKey());
                    }
                    for (String k : toRemove) {
                        subscriptionCache.remove(k);
                    }
                }
                log.info("Cleaned up subscriptions for departed node (brokerIndexMap disabled): {}", brokerId);
            }
        } catch (Exception e) {
            log.warn("Failed to cleanup subscriptions for departed node: {}", brokerId, e);
        }
    }

    public static void putSession(String clientId, SessionState sessionState) {
        if (sessionCache != null && clientId != null && sessionState != null) {
            try {
                sessionCache.put(clientId, sessionState);
            } catch (Exception e) {
                log.debug("putSession to cluster cache failed, clientId={}", clientId, e);
            }
        }
    }

    public static SessionState getSession(String clientId) {
        if (sessionCache == null || clientId == null) {
            return null;
        }
        try {
            return sessionCache.get(clientId);
        } catch (Exception e) {
            log.debug("getSession from cluster cache failed, clientId={}", clientId, e);
            return null;
        }
    }

    public static void removeSession(String clientId) {
        if (sessionCache != null && clientId != null) {
            try {
                sessionCache.remove(clientId);
            } catch (Exception e) {
                log.debug("removeSession from cluster cache failed, clientId={}", clientId, e);
            }
        }
    }

    private static void syncSubscriptionTreeFromCache() {
        SubscriptionMatcher matcher = getLocalMatcher();
        if (matcher == null || subscriptionCache == null || CLUSTER == null) return;
        // 后加入节点的本地副本需要从已有节点 rebalance 过来。即便缓存已配成 SYNC 模式，
        // 这里再显式触发并等待一次，消除 getOrCreateCache() 与全量扫描之间的竞态窗口。
        try {
            IgniteFuture<?> rebalanceFuture = CLUSTER.cache(SUBSCRIPTION_CACHE).rebalance();
            rebalanceFuture.get();
        } catch (Exception ex) {
            log.warn("[JmqttCluster] Failed to rebalance subscription cache before tree sync", ex);
        }
        try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cursor = subscriptionCache.query(new ScanQuery<>())) {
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

    private static void registerSubscriptionCacheListener() {
        if (subscriptionCache == null || CLUSTER == null) return;
        final String selfBrokerId = localBrokerId;
        ContinuousQuery<String, Subscription> q = new ContinuousQuery<>();
        // remoteFilter 会被序列化到事件发生的节点执行，必须用可序列化的 brokerId 快照；
        // 不能调用 CLUSTER.cluster().localNode().id()——那在远端节点返回的是远端自己的 id。
        q.setRemoteFilter((CacheEntryEventSerializableFilter<String, Subscription>) event -> {
            Subscription s = event.getValue() != null ? event.getValue() : event.getOldValue();
            return s == null || selfBrokerId == null || !selfBrokerId.equals(s.getBrokerId());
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
        subQueryCursor = subscriptionCache.query(q);
    }

    /**
     * 定时任务变更持续查询：
     * - CREATED/UPDATED 且 owner 是本节点 → 本地调度（owner 宕机抢占后由 UPDATED 事件驱动新 owner 接管）；
     * - REMOVED → 所有节点清本地 Timeout（跨节点 cancel 的关键）。
     *
     * localListener 内只做本地内存操作（scheduleIfOwned / cancelLocal），绝不写缓存，
     * 否则 UPDATED → listener → save → UPDATED 无限循环。
     */
    private static void registerScheduleTaskCacheListener() {
        if (scheduleTaskCache == null || CLUSTER == null) return;
        final String selfBrokerId = localBrokerId;
        ContinuousQuery<String, ScheduleTask> q = new ContinuousQuery<>();
        q.setRemoteFilter((CacheEntryEventSerializableFilter<String, ScheduleTask>) event -> {
            javax.cache.event.EventType type = event.getEventType();
            if (type == javax.cache.event.EventType.REMOVED) {
                return true;   // 删除事件推给所有节点，清本地 Timeout
            }
            ScheduleTask t = event.getValue();
            return t != null && selfBrokerId.equals(t.getOwnerBrokerId());
        });
        q.setLocalListener(events -> {
            for (CacheEntryEvent<? extends String, ? extends ScheduleTask> ev : events) {
                String timerId = ev.getKey();
                javax.cache.event.EventType type = ev.getEventType();
                try {
                    if (type == javax.cache.event.EventType.REMOVED) {
                        TimerUtil.getScheduler().cancelLocal(timerId);
                    } else if (type == javax.cache.event.EventType.CREATED
                            || type == javax.cache.event.EventType.UPDATED) {
                        TimerUtil.getScheduler().scheduleIfOwned(ev.getValue());
                    }
                } catch (Exception e) {
                    log.warn("[TaskSync] local listener failed, timerId={}, type={}", timerId, type, e);
                }
            }
        });
        scheduleTaskQueryCursor = scheduleTaskCache.query(q);
    }

    /**
     * owner 宕机时，把该节点名下所有任务 CAS 抢占过来交给本节点执行。
     * 所有存活节点都会收到 NODE_LEFT 事件并竞争，invoke 原子性保证只有一个抢到。
     * 抢占成功后改 owner 触发 UPDATED 事件，由 CQ 驱动新 owner 的 scheduleIfOwned 调度。
     */
    private static void reassignTasksOfNode(String deadBrokerId) {
        if (scheduleTaskCache == null || deadBrokerId == null) return;
        try (QueryCursor<javax.cache.Cache.Entry<String, ScheduleTask>> cur = scheduleTaskCache.query(
                new ScanQuery<>((key, value) -> value != null && deadBrokerId.equals(value.getOwnerBrokerId())))) {
            for (javax.cache.Cache.Entry<String, ScheduleTask> e : cur) {
                try {
                    Boolean won = scheduleTaskCache.invoke(e.getKey(), (entry, args) -> {
                        ScheduleTask t = entry.getValue();
                        if (t == null || !deadBrokerId.equals(t.getOwnerBrokerId())) {
                            return false;
                        }
                        t.setOwnerBrokerId((String) args[0]);
                        entry.setValue(t);
                        return true;
                    }, localBrokerId);
                    if (Boolean.TRUE.equals(won)) {
                        log.info("[TaskReassign] took over task {} from dead node {}", e.getKey(), deadBrokerId);
                    }
                } catch (Exception ex) {
                    log.warn("[TaskReassign] claim task {} failed", e.getKey(), ex);
                }
            }
        } catch (Throwable t) {
            // shutdown 期间 Ignite 已关闭会抛异常，用 Throwable 兜底
            log.warn("[TaskReassign] reassign tasks of {} failed", deadBrokerId, t);
        }
    }

    /** 当前集群存活节点的 consistentId 集合，供孤儿任务抢占时判断 owner 是否还在线 */
    public static Set<String> aliveBrokerIds() {
        if (CLUSTER == null) {
            return Collections.emptySet();
        }
        try {
            return CLUSTER.cluster().nodes().stream()
                    .map(n -> String.valueOf(n.consistentId()))
                    .collect(Collectors.toSet());
        } catch (Throwable t) {
            log.warn("[TaskOwnership] read alive nodes failed", t);
            return Collections.emptySet();
        }
    }

    private static SubscriptionMatcher getLocalMatcher() {
        try {
            return JmqttContext.getSubscriptionMatcher();
        } catch (Exception e) {
            return null;
        }
    }

    public static String subscriptionKey(String clientId, String topic) {
        return clientId + ":" + topic;
    }

    public static void putSubscription(String clientId, Subscription subscription) {
        if (isClusterEnabled() && subscriptionCache != null && clientId != null && subscription != null) {
            try {
                subscriptionCache.put(subscriptionKey(clientId, subscription.getTopic()), subscription);
                if (subscriptionIndexCache != null) {
                    Set<String> topics = subscriptionIndexCache.get(clientId);
                    Set<String> newSet = topics != null ? new HashSet<>(topics) : new HashSet<>();
                    newSet.add(subscription.getTopic());
                    subscriptionIndexCache.put(clientId, newSet);
                }
                if (subscriptionBrokerIndexCache != null && subscription.getBrokerId() != null) {
                    Set<String> ids = subscriptionBrokerIndexCache.get(subscription.getBrokerId());
                    Set<String> newIds = ids != null ? new HashSet<>(ids) : new HashSet<>();
                    newIds.add(clientId);
                    subscriptionBrokerIndexCache.put(subscription.getBrokerId(), newIds);
                }
            } catch (Exception e) {
                log.debug("putSubscription to cluster cache failed, clientId={}, topic={}", clientId, subscription.getTopic(), e);
            }
        }
    }

    public static void removeSubscription(String clientId, String topic) {
        if (subscriptionCache != null && clientId != null && topic != null) {
            try {
                String key = subscriptionKey(clientId, topic);
                Subscription existing = subscriptionCache.get(key);
                subscriptionCache.remove(key);
                if (subscriptionIndexCache != null) {
                    Set<String> topics = subscriptionIndexCache.get(clientId);
                    if (topics != null) {
                        topics.remove(topic);
                        if (topics.isEmpty()) {
                            subscriptionIndexCache.remove(clientId);
                        } else {
                            subscriptionIndexCache.put(clientId, topics);
                        }
                    }
                }
                if (existing != null && subscriptionBrokerIndexCache != null && existing.getBrokerId() != null) {
                    Set<String> remaining = subscriptionIndexCache != null ? subscriptionIndexCache.get(clientId) : null;
                    if (remaining == null || remaining.isEmpty()) {
                        Set<String> ids = subscriptionBrokerIndexCache.get(existing.getBrokerId());
                        if (ids != null) {
                            ids.remove(clientId);
                            if (ids.isEmpty()) {
                                subscriptionBrokerIndexCache.remove(existing.getBrokerId());
                            } else {
                                subscriptionBrokerIndexCache.put(existing.getBrokerId(), ids);
                            }
                        }
                    }
                }
            } catch (Exception e) {
                log.debug("removeSubscription from cluster cache failed, clientId={}, topic={}", clientId, topic, e);
            }
        }
    }

    public static void clearSubscriptionsOfClient(String clientId) {
        if (clientId == null) {
            return;
        }
        try {
            if (subscriptionIndexCache != null && subscriptionCache != null) {
                Set<String> topics = subscriptionIndexCache.getAndRemove(clientId);
                if (topics != null && !topics.isEmpty()) {
                    for (String topic : topics) {
                        subscriptionCache.remove(subscriptionKey(clientId, topic));
                    }
                }
            } else if (subscriptionCache != null) {
                try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cur = subscriptionCache.query(new ScanQuery<>(
                        (key, value) -> clientId.equals(value.getClientId())
                ))) {
                    List<String> toRemove = new ArrayList<>();
                    for (javax.cache.Cache.Entry<String, Subscription> e : cur) {
                        toRemove.add(e.getKey());
                    }
                    for (String k : toRemove) {
                        subscriptionCache.remove(k);
                    }
                }
            }
            if (subscriptionBrokerIndexCache != null) {
                try (QueryCursor<javax.cache.Cache.Entry<String, Set<String>>> cur =
                             subscriptionBrokerIndexCache.query(new ScanQuery<>())) {
                    List<String> emptyKeys = new ArrayList<>();
                    for (javax.cache.Cache.Entry<String, Set<String>> entry : cur) {
                        Set<String> ids = entry.getValue();
                        ids.remove(clientId);
                        if (ids.isEmpty()) {
                            emptyKeys.add(entry.getKey());
                        } else {
                            subscriptionBrokerIndexCache.put(entry.getKey(), ids);
                        }
                    }
                    for (String k : emptyKeys) {
                        subscriptionBrokerIndexCache.remove(k);
                    }
                }
            }
        } catch (Exception e) {
            log.debug("clearSubscriptionsOfClient from cluster cache failed, clientId={}", clientId, e);
        }
    }

    public static Set<Subscription> getSubscriptionsOfClient(String clientId) {
        if (clientId == null) {
            return null;
        }
        try {
            if (subscriptionIndexCache != null) {
                Set<String> topics = subscriptionIndexCache.get(clientId);
                if (topics != null && !topics.isEmpty()) {
                    Set<Subscription> result = new HashSet<>(topics.size());
                    for (String topic : topics) {
                        Subscription sub = subscriptionCache != null ? subscriptionCache.get(subscriptionKey(clientId, topic)) : null;
                        if (sub != null) {
                            result.add(sub);
                        }
                    }
                    return result;
                }
                return new HashSet<>();
            }
            if (subscriptionCache != null) {
                Set<Subscription> result = new HashSet<>();
                try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cur = subscriptionCache.query(new ScanQuery<>(
                        (key, value) -> clientId.equals(value.getClientId())
                ))) {
                    for (javax.cache.Cache.Entry<String, Subscription> e : cur) {
                        result.add(e.getValue());
                    }
                }
                return result;
            }
            return null;
        } catch (Exception e) {
            log.debug("getSubscriptionsOfClient from cluster cache failed, clientId={}", clientId, e);
            return null;
        }
    }

    public static Subscription getOneSubscriptionOfClient(String clientId, String topic) {
        if (subscriptionCache == null || clientId == null || topic == null) {
            return null;
        }
        try {
            return subscriptionCache.get(subscriptionKey(clientId, topic));
        } catch (Exception e) {
            log.debug("getOneSubscriptionOfClient from cluster cache failed, clientId={}, topic={}", clientId, topic, e);
            return null;
        }
    }

}
