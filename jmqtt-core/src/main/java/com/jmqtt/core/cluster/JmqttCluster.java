package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.store.SessionState;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.mqtt.timer.ScheduleTask;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheEntryEventSerializableFilter;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cluster.ClusterNode;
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

    private static IgniteCache<String, SessionState> sessionCache;

    private static IgniteCache<String, Subscription> subscriptionCache;

    private static IgniteCache<String, Set<String>> subscriptionIndexCache;

    private static IgniteCache<String, Set<String>> subscriptionBrokerIndexCache;

    private static IgniteCache<String, Message> retainCache;

    private static IgniteCache<String, Message> willCache;

    private static IgniteCache<String, List<Message>> offlineMsgCache;

    private static IgniteCache<String, ScheduleTask> scheduleTaskCache;

    private static QueryCursor<javax.cache.Cache.Entry<String, Subscription>> subQueryCursor;

    private static final ConcurrentHashMap<String, Long> subEventDedup = new ConcurrentHashMap<>();
    private static final long SUB_EVENT_DEDUP_WINDOW_MS = 5000L;

    private static ClusterMessageDispatcher clusterMessageDispatcher;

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

        syncSubscriptionTreeFromCache();
        registerSubscriptionCacheListener();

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

            TcpDiscoverySpi discovery = new TcpDiscoverySpi();
            discovery.setLocalAddress(clusterCfg.getLocalAddress());
            discovery.setLocalPort(clusterCfg.getPort());
            discovery.setForceServerMode(true);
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
            commSpi.setLocalPort(clusterCfg.getPort() + 1);
            commSpi.setLocalPortRange(10);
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
            } catch (Exception e) {
                log.warn("[JmqttCluster] Failed to activate cluster", e);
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
        c.setDataRegionName("jmqtt-hot");
        return c;
    }

    private static CacheConfiguration<String, Set<String>> subscriptionIndexCacheConfig() {
        CacheConfiguration<String, Set<String>> c = new CacheConfiguration<>(SUBSCRIPTION_INDEX_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-hot");
        return c;
    }

    private static CacheConfiguration<String, Set<String>> subscriptionBrokerIndexCacheConfig() {
        CacheConfiguration<String, Set<String>> c = new CacheConfiguration<>(SUBSCRIPTION_BROKER_INDEX_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-hot");
        return c;
    }

    private static CacheConfiguration<String, Message> retainCacheConfig() {
        CacheConfiguration<String, Message> c = new CacheConfiguration<>(RETAIN_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        return c;
    }

    private static CacheConfiguration<String, Message> willCacheConfig() {
        CacheConfiguration<String, Message> c = new CacheConfiguration<>(WILL_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        return c;
    }

    private static CacheConfiguration<String, List<Message>> offlineMsgCacheConfig() {
        CacheConfiguration<String, List<Message>> c = new CacheConfiguration<>(OFFLINE_MSG_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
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
        if (CLUSTER != null) {
            ClusterNode target = findNode(brokerId);
            if (target == null) {
                log.warn("unicast message to {} failed, broker not found.", brokerId);
                return;
            }
            clusterMessageDispatcher.unicast(target, message);
        } else {
            log.warn("unicast message to {} failed, cluster not initialized.", brokerId);
        }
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

    public static IgniteCache<String, SessionState> getSessionCache() {
        return sessionCache;
    }

    public static IgniteCache<String, Subscription> getSubscriptionCache() {
        return subscriptionCache;
    }

    public static IgniteCache<String, Message> getRetainCache() {
        return retainCache;
    }

    public static IgniteCache<String, Message> getWillCache() {
        return willCache;
    }

    public static IgniteCache<String, List<Message>> getOfflineMsgCache() {
        return offlineMsgCache;
    }

    public static IgniteCache<String, ScheduleTask> getScheduleTaskCache() {
        return scheduleTaskCache;
    }

    public static boolean isClusterEnabled() {
        return CLUSTER != null && sessionCache != null;
    }

    static ClusterNode findNode(String brokerId) {
        ClusterNode n = memberMap.get(brokerId);
        if (n != null) return n;
        for (ClusterNode node : CLUSTER.cluster().nodes()) {
            if (node.consistentId().toString().equals(brokerId)) {
                memberMap.put(brokerId, node);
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
        if (matcher == null || subscriptionCache == null) return;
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
        UUID selfId = CLUSTER.cluster().localNode().id();
        ContinuousQuery<String, Subscription> q = new ContinuousQuery<>();
        q.setRemoteFilter((CacheEntryEventSerializableFilter<String, Subscription>) event ->
                !selfId.equals(CLUSTER.cluster().localNode().id()));
        q.setLocalListener(events -> {
            long now = System.currentTimeMillis();
            for (CacheEntryEvent<? extends String, ? extends Subscription> ev : events) {
                String key = ev.getKey();
                if (key != null) {
                    Long prev = subEventDedup.put(key, now);
                    if (prev != null && (now - prev) < SUB_EVENT_DEDUP_WINDOW_MS) {
                        log.debug("[SubSync] Dedup skipped duplicate key={}", key);
                        continue;
                    }
                    subEventDedup.entrySet().removeIf(e -> (now - e.getValue()) > SUB_EVENT_DEDUP_WINDOW_MS);
                }

                SubscriptionMatcher matcher = getLocalMatcher();
                if (matcher == null) continue;
                Subscription sub = ev.getValue();
                javax.cache.event.EventType type = ev.getEventType();
                if (type == javax.cache.event.EventType.CREATED || type == javax.cache.event.EventType.UPDATED) {
                    if (sub != null) {
                        boolean subscribe = matcher.subscribe(sub);
                        log.info("[SubSync] Subscribe from remote: key={}, topic={}, result={}", key, sub.getTopic(), subscribe);
                        log.debug("[SubSync] Subscribe from remote: key={}, topic={}", key, sub.getTopic());
                    }
                } else if (type == javax.cache.event.EventType.REMOVED) {
                    Subscription oldSub = ev.getOldValue();
                    if (oldSub != null) {
                        matcher.unSubscribe(oldSub.getTopic(), oldSub.getClientId());
                        log.debug("[SubSync] Unsubscribe from remote: key={}, topic={}", key, oldSub.getTopic());
                    } else if (key != null) {
                        int idx = key.indexOf(':');
                        if (idx > 0) {
                            matcher.unSubscribe(key.substring(idx + 1), key.substring(0, idx));
                        }
                    }
                }
            }
        });
        try {
            subQueryCursor = subscriptionCache.query(q);
            log.info("[JmqttCluster] Subscription continuous query registered for cross-node subscription tree sync");
        } catch (Exception ex) {
            log.warn("[JmqttCluster] Failed to register subscription continuous query", ex);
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
