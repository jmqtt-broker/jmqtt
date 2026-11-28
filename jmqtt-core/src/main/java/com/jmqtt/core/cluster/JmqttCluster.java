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
import com.jmqtt.core.cluster.seria.KryoSerializer;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.store.SessionState;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Getter
public class JmqttCluster {

    private static final String BROADCAST_TOPIC = "jmqtt-broadcast";
    private static final String KEEPER_BROADCAST_TOPIC = "jmqtt-keeper-broadcast";
    private static final String SESSION_IMAP_NAME = "jmqtt-session";
    private static final String SUBSCRIPTION_IMAP_NAME = "jmqtt-subscription";

    private static final String INSTANCE_NAME = "instanceName";
    private static final String INSTANCE_ROLE = "instanceRole";

    private static volatile HazelcastInstance CLUSTER;

    private static final AtomicBoolean SHUTTING_DOWN = new AtomicBoolean(false);

    private static final Map<String, Member> memberMap = new ConcurrentHashMap<>();

    private static IMap<String, SessionState> sessionMap;

    private static IMap<String, Subscription> subscriptionMap;

    private static ClusterMessageDispatcher clusterMessageDispatcher;

    private JmqttCluster() {

    }

    public static synchronized void start(ClusterConfig config) throws Exception {
        if (CLUSTER != null) {
            return;
        }
        if (config == null || !Boolean.TRUE.equals(config.getEnable())) {
            log.info("jmqtt broker run in local mode (cluster disabled).");
            return;
        }
        String localBrokerId = config.getCurrentNodeName();
        createCluster(config);
        sessionMap = CLUSTER.getMap(SESSION_IMAP_NAME);
        sessionMap.addEntryListener(new SessionEntryListener(), true);
        subscriptionMap = CLUSTER.getMap(SUBSCRIPTION_IMAP_NAME);
        subscriptionMap.addEntryListener(new SubscriptionEntryListener(), true);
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
                log.warn("member {} joined to cluster.", m);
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
        log.info("jmqtt cluster started, currentNodeName = {}, members = {}", config.getCurrentNodeName(), CLUSTER.getCluster().getMembers());
    }

    private static void createCluster(ClusterConfig config) throws Exception {
        if (CLUSTER == null) {
            System.setProperty("hazelcast.logging.type", "slf4j");
            Config hazelcastConfig = new Config();
            hazelcastConfig.setClusterName(config.getClusterName());
            hazelcastConfig.setInstanceName(config.getCurrentNodeName());

            hazelcastConfig.getMemberAttributeConfig().setAttribute(INSTANCE_NAME, config.getCurrentNodeName());
            hazelcastConfig.getMemberAttributeConfig().setAttribute(INSTANCE_ROLE, config.getRole().name());

            // 使用Kryo序列化器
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
            sessionMapConfig.setBackupCount(1);
            hazelcastConfig.addMapConfig(sessionMapConfig);

            MapConfig subscriptionMapConfig = new MapConfig(SUBSCRIPTION_IMAP_NAME);
            subscriptionMapConfig.setBackupCount(1);
            hazelcastConfig.addMapConfig(subscriptionMapConfig);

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
            sessionMap.entrySet().removeIf(e -> brokerId.equals(e.getValue().getBrokerId()));
            log.info("Cleaned up sessions for departed node: {}", brokerId);
        } catch (Exception e) {
            log.warn("Failed to cleanup sessions for departed node: {}", brokerId, e);
        }
    }

    private static void cleanupSubscriptionsOfNode(String brokerId) {
        if (subscriptionMap == null || brokerId == null) {
            return;
        }
        try {
            subscriptionMap.entrySet().removeIf(e -> brokerId.equals(e.getValue().getBrokerId()));
            log.info("Cleaned up subscriptions for departed node: {}", brokerId);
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
        if (subscriptionMap != null && clientId != null && subscription != null) {
            try {
                subscriptionMap.put(subscriptionKey(clientId, subscription.getTopic()), subscription);
            } catch (Exception e) {
                log.debug("putSubscription to cluster IMap failed, clientId={}, topic={}", clientId, subscription.getTopic(), e);
            }
        }
    }

    public static void removeSubscription(String clientId, String topic) {
        if (subscriptionMap != null && clientId != null && topic != null) {
            try {
                subscriptionMap.remove(subscriptionKey(clientId, topic));
            } catch (Exception e) {
                log.debug("removeSubscription from cluster IMap failed, clientId={}, topic={}", clientId, topic, e);
            }
        }
    }

    public static void clearSubscriptionsOfClient(String clientId) {
        if (subscriptionMap == null || clientId == null) {
            return;
        }
        try {
            subscriptionMap.entrySet().removeIf(e -> clientId.equals(e.getValue().getClientId()));
        } catch (Exception e) {
            log.debug("clearSubscriptionsOfClient from cluster IMap failed, clientId={}", clientId, e);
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
                JmqttContext.getSessionStore().storeSessionLocalOnlyAsync(state);
            } catch (Exception e) {
                log.warn("EntryListener storeSessionLocalOnlyAsync failed, clientId={}", clientId, e);
            }
            if (SessionState.StateEnum.ONLINE.equals(state.getState())) {
                ClientSession local = ClientManager.getClient(clientId);
                if (local != null) {
                    log.info("[Cluster] client {} connected to remote broker {}, kicking local connection.", clientId, state.getBrokerId());
                    MessageUtil.sendDisconnect(local, Reason.SESSION_TAKEN_OVER);
                    JmqttContext.getSessionStore().clearSession(clientId, true);
                }
            }
        }

        private void handleRemoteSessionRemoved(EntryEvent<String, SessionState> event) {
            String clientId = event.getKey();
            try {
                ClientManager.removeClient(clientId);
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
