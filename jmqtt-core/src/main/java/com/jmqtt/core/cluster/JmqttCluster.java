package com.jmqtt.core.cluster;

import com.hazelcast.cluster.Member;
import com.hazelcast.cluster.MembershipAdapter;
import com.hazelcast.cluster.MembershipEvent;
import com.hazelcast.collection.IQueue;
import com.hazelcast.config.*;
import com.hazelcast.core.EntryAdapter;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicates;
import com.jmqtt.core.cluster.seria.KryoSerializer;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.store.SessionState;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Getter
public class JmqttCluster {

    private static final String BROADCAST_TOPIC = "jmqtt-broadcast";
    private static final String KEEPER_BROADCAST_TOPIC = "jmqtt-keeper-broadcast";
    private static final String SESSION_IMAP_NAME = "jmqtt-session";
    private static final String SUBSCRIPTION_IMAP_NAME = "jmqtt-subscription";
    private static final String SUBSCRIPTION_INDEX_IMAP_NAME = "jmqtt-subscription-index";
    private static final String SUBSCRIPTION_BROKER_INDEX_IMAP_NAME = "jmqtt-subscription-broker-index";

    private static final String INSTANCE_NAME = "instanceName";
    private static final String INSTANCE_ROLE = "instanceRole";

    private static volatile HazelcastInstance CLUSTER;

    private static final AtomicBoolean SHUTTING_DOWN = new AtomicBoolean(false);

    private static final Map<String, Member> memberMap = new ConcurrentHashMap<>();

    private static IMap<String, SessionState> sessionMap;

    private static IMap<String, Subscription> subscriptionMap;

    private static IMap<String, Set<String>> subscriptionIndexMap;

    private static IMap<String, Set<String>> subscriptionBrokerIndexMap;

    private static ClusterMessageDispatcher clusterMessageDispatcher;

    private JmqttCluster() {

    }

    public static synchronized void start(ClusterConfig config) throws Exception {
        if (CLUSTER != null) {
            return;
        }
        String localBrokerId = config.getCurrentNodeName();
        createCluster(config);
        ClusterUserStore.init(CLUSTER);
        sessionMap = CLUSTER.getMap(SESSION_IMAP_NAME);
        sessionMap.addEntryListener(new SessionEntryListener(), true);
        subscriptionMap = CLUSTER.getMap(SUBSCRIPTION_IMAP_NAME);
        subscriptionMap.addEntryListener(new SubscriptionEntryListener(), true);
        subscriptionIndexMap = CLUSTER.getMap(SUBSCRIPTION_INDEX_IMAP_NAME);
        subscriptionBrokerIndexMap = CLUSTER.getMap(SUBSCRIPTION_BROKER_INDEX_IMAP_NAME);
        clusterMessageDispatcher = new ClusterMessageDispatcher(localBrokerId, ClusterConfig.Role.keeper.equals(config.getRole()),
                CLUSTER.getTopic(JmqttCluster.BROADCAST_TOPIC), CLUSTER.getTopic(JmqttCluster.KEEPER_BROADCAST_TOPIC), CLUSTER.getQueue(localBrokerId));
        clusterMessageDispatcher.start();
        CLUSTER.getCluster().getMembers().forEach(m -> {
            memberMap.put(m.getAttribute(INSTANCE_NAME), m);
        });
        CLUSTER.getCluster().addMembershipListener(new MembershipAdapter() {
            @Override
            public void memberAdded(MembershipEvent event) {
                Member m = event.getMember();
                log.info("member {} joined to cluster.", m);
                memberMap.put(m.getAttribute(INSTANCE_NAME), m);
            }

            @Override
            public void memberRemoved(MembershipEvent event) {
                Member m = event.getMember();
                String removedNodeName = m.getAttribute(INSTANCE_NAME);
                log.warn("member {} left cluster, cleaning its sessions & subscriptions from IMap.", removedNodeName);
                memberMap.remove(removedNodeName);
                cleanupSessionsOfNode(removedNodeName);
                cleanupSubscriptionsOfNode(removedNodeName);
            }
        });
        asyncReplayToLocal();
        log.info("jmqtt cluster started, currentNodeName = {}, members = {}", config.getCurrentNodeName(), CLUSTER.getCluster().getMembers());
    }

    private static void asyncReplayToLocal() {
        Thread.startVirtualThread(() -> {
            try {
                replaySubscriptions();
                replaySessions();
            } catch (Throwable t) {
                log.error("asyncReplayToLocal failed", t);
            }
        });
    }

    private static void replaySubscriptions() {
        SubscriptionMatcher matcher = JmqttContext.getSubscriptionMatcher();
        if (subscriptionMap == null || matcher == null) {
            return;
        }
        long start = System.nanoTime();
        int subCount = 0;
        Iterator<Map.Entry<String, Subscription>> it = subscriptionMap.iterator(1000);
        while (it.hasNext()) {
            Subscription sub = it.next().getValue();
            if (sub != null) {
                matcher.subscribe(sub);
                subCount++;
            }
        }
        if (subCount > 0) {
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            log.info("[Replay] Subscriptions replayed: {} remote, {}ms", subCount, elapsed);
        }
    }

    private static void replaySessions() {
        String localBrokerId = JmqttContext.currentNodeName();
        if (sessionMap == null) {
            return;
        }
        long start = System.nanoTime();
        int sessionCount = 0;
        var sessionStore = JmqttContext.getSessionStore();
        var it = sessionMap.iterator(1000);
        while (it.hasNext()) {
            SessionState state = it.next().getValue();
            if (state != null && !localBrokerId.equals(state.getBrokerId())) {
                sessionStore.storeSessionLocalOnlyAsync(state);
                sessionCount++;
            }
        }
        if (sessionCount > 0) {
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            log.info("[Replay] Sessions queued to DB: {} remote, {}ms", sessionCount, elapsed);
        }
    }

    private static void createCluster(ClusterConfig config) throws Exception {
        if (CLUSTER == null) {
            System.setProperty("hazelcast.logging.type", "slf4j");
            Config hazelcastConfig = new Config();
            hazelcastConfig.setClusterName(config.getClusterName());
            hazelcastConfig.setInstanceName(config.getCurrentNodeName());

            hazelcastConfig.getMemberAttributeConfig().setAttribute(INSTANCE_NAME, config.getCurrentNodeName());
            hazelcastConfig.getMemberAttributeConfig().setAttribute(INSTANCE_ROLE, config.getRole().name());

            hazelcastConfig.getSerializationConfig().setGlobalSerializerConfig(
                    new GlobalSerializerConfig().setImplementation(new KryoSerializer()).setOverrideJavaSerialization(true)
            );

            NetworkConfig network = hazelcastConfig.getNetworkConfig();
            network.setPort(config.getPort());

            JoinConfig join = network.getJoin();
            join.getAutoDetectionConfig().setEnabled(false);
            join.getMulticastConfig().setEnabled(false);

            TcpIpConfig tcpIpConfig = join.getTcpIpConfig().setEnabled(true);
            config.getSeedNodes().forEach(tcpIpConfig::addMember);

            // p2p消息
            QueueConfig queueConfig = new QueueConfig(config.getCurrentNodeName());
            queueConfig.setAsyncBackupCount(0);
            hazelcastConfig.addQueueConfig(queueConfig);

            // 广播消息
            TopicConfig broadcastTopic = new TopicConfig(BROADCAST_TOPIC);
            broadcastTopic.setMultiThreadingEnabled(true);
            hazelcastConfig.addTopicConfig(broadcastTopic);

            hazelcastConfig.setProperty("hazelcast.shutdownhook.enabled", "false");

            MapConfig sessionMapConfig = new MapConfig(SESSION_IMAP_NAME);
            sessionMapConfig.setTimeToLiveSeconds(86400);
            sessionMapConfig.setAsyncBackupCount(1);
            hazelcastConfig.addMapConfig(sessionMapConfig);

            MapConfig subscriptionMapConfig = new MapConfig(SUBSCRIPTION_IMAP_NAME);
            subscriptionMapConfig.setAsyncBackupCount(1);
            hazelcastConfig.addMapConfig(subscriptionMapConfig);

            MapConfig subscriptionIndexMapConfig = new MapConfig(SUBSCRIPTION_INDEX_IMAP_NAME);
            subscriptionIndexMapConfig.setAsyncBackupCount(1);
            hazelcastConfig.addMapConfig(subscriptionIndexMapConfig);

            MapConfig subscriptionBrokerIndexMapConfig = new MapConfig(SUBSCRIPTION_BROKER_INDEX_IMAP_NAME);
            subscriptionBrokerIndexMapConfig.setAsyncBackupCount(1);
            hazelcastConfig.addMapConfig(subscriptionBrokerIndexMapConfig);

            MapConfig userMapConfig = new MapConfig(ClusterUserStore.USER_IMAP_NAME);
            userMapConfig.setAsyncBackupCount(0);
            userMapConfig.setBackupCount(0);
            userMapConfig.setTimeToLiveSeconds(0);
            hazelcastConfig.addMapConfig(userMapConfig);

            CLUSTER = Hazelcast.newHazelcastInstance(hazelcastConfig);

        }
    }

    public static void shutdown() {
        if (!SHUTTING_DOWN.compareAndSet(false, true)) {
            return;
        }
        if (CLUSTER != null) {
            log.info("Hazelcast cluster shutdown.");
            if (clusterMessageDispatcher != null) {
                clusterMessageDispatcher.stop();
            }
            try {
                CLUSTER.shutdown();
            } catch (Exception ignored) {
            }
            CLUSTER = null;
            memberMap.clear();
        }
    }

    /**
     * 广播集群消息
     *
     * @param message 要广播的消息对象
     */
    public static void broadcast(ClusterMessage<?> message) {
        if (CLUSTER != null) {
            clusterMessageDispatcher.broadcast(message);
        } else {
            log.warn("broadcast message failed, cluster not initialized.");
        }
    }

    /**
     * 单播集群消息
     *
     * @param brokerId 目标broker ID
     * @param message  要单播的消息对象
     */
    public static void unicast(String brokerId, ClusterMessage<?> message) {
        if (CLUSTER != null) {
            if (!memberMap.containsKey(brokerId)) {
                log.warn("unicast message to {} failed, broker not found.", brokerId);
                return;
            }
            IQueue<ClusterMessage<?>> target = CLUSTER.getQueue(brokerId);
            clusterMessageDispatcher.unicast(target, message);
        } else {
            log.warn("unicast message to {} failed, cluster not initialized.", brokerId);
        }
    }

    /**
     * 广播集群消息给keeper节点
     *
     * @param message 要广播的消息对象
     */
    public static void broadcastToKeeper(ClusterMessage<?> message) {
        if (CLUSTER != null) {
            if (memberMap.values().stream().noneMatch(m -> m.getAttribute(INSTANCE_ROLE).equals(ClusterConfig.Role.keeper.name()))) {
                log.warn("broadcastToKeeper message failed, no keeper node found.");
                return;
            }
            clusterMessageDispatcher.broadcastToKeeper(message);
        } else {
            log.warn("broadcastToKeeper message failed, cluster not initialized.");
        }
    }

    public static boolean isKeeper() {
        return clusterMessageDispatcher.isKeeper();
    }

    public static HazelcastInstance getCluster() {
        return CLUSTER;
    }

    public static IMap<String, SessionState> getSessionMap() {
        return sessionMap;
    }

    public static boolean isClusterEnabled() {
        return CLUSTER != null && sessionMap != null;
    }

    private static void cleanupSessionsOfNode(String brokerId) {
        if (sessionMap == null || brokerId == null) {
            return;
        }
        try {
            sessionMap.removeAll(Predicates.equal("brokerId", brokerId));
            log.info("Cleaned up sessions for departed node: {}", brokerId);
        } catch (Exception e) {
            log.warn("Failed to cleanup sessions for departed node: {}", brokerId, e);
        }
    }

    private static void cleanupSubscriptionsOfNode(String brokerId) {
        if (brokerId == null) {
            return;
        }
        try {
            if (subscriptionBrokerIndexMap != null) {
                Set<String> clientIds = subscriptionBrokerIndexMap.remove(brokerId);
                if (clientIds != null && !clientIds.isEmpty()) {
                    int count = 0;
                    for (String clientId : clientIds) {
                        Set<String> topics = subscriptionIndexMap != null ? subscriptionIndexMap.remove(clientId) : null;
                        if (topics != null) {
                            for (String topic : topics) {
                                if (subscriptionMap != null) {
                                    subscriptionMap.remove(subscriptionKey(clientId, topic));
                                }
                                count++;
                            }
                        }
                    }
                    log.info("Cleaned up {} subscriptions for departed node: {}", count, brokerId);
                }
            } else if (subscriptionMap != null) {
                subscriptionMap.removeAll(Predicates.equal("brokerId", brokerId));
                log.info("Cleaned up subscriptions for departed node (brokerIndexMap disabled): {}", brokerId);
            }
        } catch (Exception e) {
            log.warn("Failed to cleanup subscriptions for departed node: {}", brokerId, e);
        }
    }

    public static void putSession(String clientId, SessionState sessionState) {
        if (sessionMap != null && clientId != null && sessionState != null) {
            try {
                sessionMap.put(clientId, sessionState);
            } catch (Exception e) {
                log.debug("putSession to cluster IMap failed, clientId={}", clientId, e);
            }
        }
    }

    public static SessionState getSession(String clientId) {
        if (sessionMap == null || clientId == null) {
            return null;
        }
        try {
            return sessionMap.get(clientId);
        } catch (Exception e) {
            log.debug("getSession from cluster IMap failed, clientId={}", clientId, e);
            return null;
        }
    }

    public static void removeSession(String clientId) {
        if (sessionMap != null && clientId != null) {
            try {
                sessionMap.remove(clientId);
            } catch (Exception e) {
                log.debug("removeSession from cluster IMap failed, clientId={}", clientId, e);
            }
        }
    }

    public static String subscriptionKey(String clientId, String topic) {
        return clientId + ":" + topic;
    }

    public static void putSubscription(String clientId, Subscription subscription) {
        if (isClusterEnabled() && subscriptionMap != null && clientId != null && subscription != null) {
            try {
                subscriptionMap.put(subscriptionKey(clientId, subscription.getTopic()), subscription);
                if (subscriptionIndexMap != null) {
                    subscriptionIndexMap.compute(clientId, (k, topics) -> {
                        Set<String> set = topics != null ? topics : new HashSet<>();
                        set.add(subscription.getTopic());
                        return set;
                    });
                }
                if (subscriptionBrokerIndexMap != null && subscription.getBrokerId() != null) {
                    subscriptionBrokerIndexMap.compute(subscription.getBrokerId(), (k, ids) -> {
                        Set<String> set = ids != null ? ids : new HashSet<>();
                        set.add(clientId);
                        return set;
                    });
                }
            } catch (Exception e) {
                log.debug("putSubscription to cluster IMap failed, clientId={}, topic={}", clientId, subscription.getTopic(), e);
            }
        }
    }

    public static void removeSubscription(String clientId, String topic) {
        if (subscriptionMap != null && clientId != null && topic != null) {
            try {
                String key = subscriptionKey(clientId, topic);
                Subscription existing = subscriptionMap.get(key);
                subscriptionMap.remove(key);
                if (subscriptionIndexMap != null) {
                    subscriptionIndexMap.computeIfPresent(clientId, (k, topics) -> {
                        topics.remove(topic);
                        return topics.isEmpty() ? null : topics;
                    });
                }
                if (existing != null && subscriptionBrokerIndexMap != null && existing.getBrokerId() != null) {
                    Set<String> remaining = subscriptionIndexMap != null ? subscriptionIndexMap.get(clientId) : null;
                    if (remaining == null || remaining.isEmpty()) {
                        subscriptionBrokerIndexMap.computeIfPresent(existing.getBrokerId(), (k, ids) -> {
                            ids.remove(clientId);
                            return ids.isEmpty() ? null : ids;
                        });
                    }
                }
            } catch (Exception e) {
                log.debug("removeSubscription from cluster IMap failed, clientId={}, topic={}", clientId, topic, e);
            }
        }
    }

    public static void clearSubscriptionsOfClient(String clientId) {
        if (clientId == null) {
            return;
        }
        try {
            if (subscriptionIndexMap != null && subscriptionMap != null) {
                Set<String> topics = subscriptionIndexMap.remove(clientId);
                if (topics != null && !topics.isEmpty()) {
                    for (String topic : topics) {
                        subscriptionMap.remove(subscriptionKey(clientId, topic));
                    }
                }
            } else if (subscriptionMap != null) {
                subscriptionMap.entrySet().removeIf(e -> clientId.equals(e.getValue().getClientId()));
            }
            if (subscriptionBrokerIndexMap != null) {
                for (Map.Entry<String, Set<String>> entry : subscriptionBrokerIndexMap.entrySet()) {
                    entry.getValue().remove(clientId);
                }
                subscriptionBrokerIndexMap.entrySet().removeIf(e -> e.getValue().isEmpty());
            }
        } catch (Exception e) {
            log.debug("clearSubscriptionsOfClient from cluster IMap failed, clientId={}", clientId, e);
        }
    }

    public static Set<Subscription> getSubscriptionsOfClient(String clientId) {
        if (clientId == null) {
            return null;
        }
        try {
            if (subscriptionIndexMap != null) {
                Set<String> topics = subscriptionIndexMap.get(clientId);
                if (topics != null && !topics.isEmpty()) {
                    Set<Subscription> result = new HashSet<>(topics.size());
                    for (String topic : topics) {
                        Subscription sub = subscriptionMap != null ? subscriptionMap.get(subscriptionKey(clientId, topic)) : null;
                        if (sub != null) {
                            result.add(sub);
                        }
                    }
                    return result;
                }
                return new HashSet<>();
            }
            if (subscriptionMap != null) {
                Set<Subscription> result = new HashSet<>();
                for (Subscription subscription : subscriptionMap.values()) {
                    if (clientId.equals(subscription.getClientId())) {
                        result.add(subscription);
                    }
                }
                return result;
            }
            return null;
        } catch (Exception e) {
            log.debug("getSubscriptionsOfClient from cluster IMap failed, clientId={}", clientId, e);
            return null;
        }
    }

    public static Subscription getOneSubscriptionOfClient(String clientId, String topic) {
        if (subscriptionMap == null || clientId == null || topic == null) {
            return null;
        }
        try {
            return subscriptionMap.get(subscriptionKey(clientId, topic));
        } catch (Exception e) {
            log.debug("getOneSubscriptionOfClient from cluster IMap failed, clientId={}, topic={}", clientId, topic, e);
            return null;
        }
    }

    static class SessionEntryListener extends EntryAdapter<String, SessionState> {

        @Override
        public void entryAdded(EntryEvent<String, SessionState> event) {
            handleRemoteSession(event);
        }

        @Override
        public void entryUpdated(EntryEvent<String, SessionState> event) {
            handleRemoteSession(event);
        }

        @Override
        public void entryRemoved(EntryEvent<String, SessionState> event) {
            handleRemoteSessionRemoved(event);
        }

        private void handleRemoteSession(EntryEvent<String, SessionState> event) {
            SessionState state = event.getValue();
            if (state == null) {
                return;
            }
            if (JmqttContext.currentNodeName().equals(state.getBrokerId())) {
                return;
            }
            String clientId = event.getKey();
            try {
                if (SessionState.StateEnum.ONLINE.equals(state.getState())) {
                    ClientSession local = ClientManager.getClient(clientId);
                    if (local != null) {
                        log.info("[Cluster] client {} connected to remote broker {}, kicking local connection.", clientId, state.getBrokerId());
                        ClientManager.removeClient(clientId);
                        MessageUtil.sendDisconnect(local, Reason.SESSION_TAKEN_OVER);
                        JmqttContext.getSessionStore().clearSession(clientId, true);
                    }
                }
                JmqttContext.getSessionStore().storeSessionLocalOnlyAsync(state);
            } catch (Exception e) {
                log.warn("EntryListener storeSessionLocalOnlyAsync failed, clientId={}", clientId, e);
            }
        }

        private void handleRemoteSessionRemoved(EntryEvent<String, SessionState> event) {
            SessionState state = event.getOldValue();
            if (state == null) {
                return;
            }
            if (JmqttContext.currentNodeName().equals(state.getBrokerId())) {
                return;
            }
            String clientId = event.getKey();
            try {
                state.setOfflineTime(System.currentTimeMillis());
                state.setState(SessionState.StateEnum.NEVER_CONNECTED);
                JmqttContext.getSessionStore().storeSession(state);
            } catch (Exception e) {
                log.warn("EntryListener removeClient failed, clientId={}", clientId, e);
            }
        }
    }

    static class SubscriptionEntryListener extends EntryAdapter<String, Subscription> {

        @Override
        public void entryAdded(EntryEvent<String, Subscription> event) {
            handleRemoteSubscriptionAddOrUpdate(event);
        }

        @Override
        public void entryUpdated(EntryEvent<String, Subscription> event) {
            handleRemoteSubscriptionAddOrUpdate(event);
        }

        @Override
        public void entryRemoved(EntryEvent<String, Subscription> event) {
            handleRemoteSubscriptionRemoved(event);
        }

        private void handleRemoteSubscriptionAddOrUpdate(EntryEvent<String, Subscription> event) {
            Subscription subscription = event.getValue();
            if (subscription == null) {
                return;
            }
            if (JmqttContext.currentNodeName().equals(subscription.getBrokerId())) {
                return;
            }
            String clientId = subscription.getClientId();
            String topic = subscription.getTopic();
            try {
                JmqttContext.getSubscriptionMatcher().subscribe(subscription);
                JmqttContext.getSessionStore().storeSubscriptionLocalOnlyAsync(subscription);
            } catch (Exception e) {
                log.warn("EntryListener subscription add/update failed, clientId={}, topic={}", clientId, topic, e);
            }
        }

        private void handleRemoteSubscriptionRemoved(EntryEvent<String, Subscription> event) {
            Subscription subscription = event.getOldValue();
            if (subscription == null) {
                return;
            }
            if (JmqttContext.currentNodeName().equals(subscription.getBrokerId())) {
                return;
            }
            String clientId = subscription.getClientId();
            String topic = subscription.getTopic();
            try {
                JmqttContext.getSubscriptionMatcher().unSubscribe(topic, clientId);
                JmqttContext.getSessionStore().delSubscriptionLocalOnlyAsync(clientId, topic);
            } catch (Exception e) {
                log.warn("EntryListener subscription remove failed, clientId={}, topic={}", clientId, topic, e);
            }
        }
    }

}
