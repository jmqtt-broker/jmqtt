package com.jmqtt.core.cluster;

import com.hazelcast.cluster.Member;
import com.hazelcast.cluster.MembershipAdapter;
import com.hazelcast.cluster.MembershipEvent;
import com.hazelcast.collection.IQueue;
import com.hazelcast.config.*;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.jmqtt.core.cluster.seria.KryoSerializer;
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

    private static final String INSTANCE_NAME = "instanceName";
    private static final String INSTANCE_ROLE = "instanceRole";

    private static volatile HazelcastInstance CLUSTER;

    private static final AtomicBoolean SHUTTING_DOWN = new AtomicBoolean(false);

    private static final Map<String, Member> memberMap = new ConcurrentHashMap<>();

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
                log.warn("member {} left cluster.", m);
                memberMap.remove(m.getAttribute(INSTANCE_NAME));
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

}
