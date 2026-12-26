package com.jmqtt.core.cluster;

import com.jmqtt.core.cluster.record.ClusterMessage;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.timer.ScheduleTask;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteAtomicLong;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.events.DiscoveryEvent;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Getter
public class JmqttCluster {

    static final String BROADCAST_TOPIC = "jmqtt-broadcast";
    static final String KEEPER_BROADCAST_TOPIC = "jmqtt-keeper-broadcast";

    private static volatile Ignite CLUSTER;

    private static final AtomicBoolean SHUTTING_DOWN = new AtomicBoolean(false);

    private static final Map<String, ClusterNode> memberMap = new ConcurrentHashMap<>();

    private static ClusterMessageDispatcher clusterMessageDispatcher;

    /**
     * 本节点 brokerId，供 DiscoveryEvent 节点离开抢占、以及 CQ filter 排除自身事件
     */
    private static volatile String localBrokerId;

    /**
     * 集群级延迟消息并发计数，替代各节点独立的 JVM 静态计数
     */
    @Getter
    private static IgniteAtomicLong delayPubCounter;

    private JmqttCluster() {
    }

    public static synchronized void start(ClusterConfig config, BrokerConfig brokerConfig) throws Exception {
        if (CLUSTER != null) {
            return;
        }
        String localBrokerId = config.getCurrentNodeName();
        JmqttCluster.localBrokerId = localBrokerId;
        // 阶段 1：Ignite 实例构建 / 激活 / baseline 委托给 IgniteBootstrap
        CLUSTER = IgniteBootstrap.start(config, brokerConfig);

        ClusterUserStore.init(CLUSTER);

        // 阶段 2：10 个缓存的定义与持有委托给 ClusterCacheRegistry
        ClusterCacheRegistry.init(CLUSTER);

        ClusterAclStore.init(CLUSTER);
        ClusterBlacklistStore.init(CLUSTER);

        // 集群级延迟消息并发计数（替代 JVM 静态计数）
        delayPubCounter = CLUSTER.atomicLong("jmqtt-delay-pub-count", 0, true);

        // 阶段 4：订阅树同步 + 两套 CQ 注册委托给各自 Sync 类，编排顺序保持原样
        SubscriptionSync.start(CLUSTER, localBrokerId);
        ScheduleTaskSync.start(CLUSTER, localBrokerId);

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
                // 阶段 3：session/subscription 清理委托给各自 Store
                SessionClusterStore.cleanupSessionsOfNode(removedNodeName);
                SubscriptionClusterStore.cleanupSubscriptionsOfNode(removedNodeName);
                ScheduleTaskSync.reassignTasksOfNode(CLUSTER, localBrokerId, removedNodeName);
            }
            return true;
        }, org.apache.ignite.events.EventType.EVT_NODE_JOINED, org.apache.ignite.events.EventType.EVT_NODE_LEFT, org.apache.ignite.events.EventType.EVT_NODE_FAILED);

        log.info("jmqtt cluster started (Ignite), currentNodeName = {}, members = {}",
                localBrokerId, CLUSTER.cluster().nodes());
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
            // 阶段 4：两套 CQ 游标关闭委托给各自 Sync 类
            SubscriptionSync.close();
            ScheduleTaskSync.close();
            ClusterUserStore.close();
            ClusterAclStore.close();
            ClusterBlacklistStore.close();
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

    public static boolean unicast(String brokerId, ClusterMessage<?> message) {
        if (CLUSTER == null || clusterMessageDispatcher == null) {
            log.warn("unicast message to {} failed, cluster not initialized.", brokerId);
            return false;
        }
        ClusterNode target = findNode(brokerId);
        if (target == null) {
            log.warn("unicast message to {} failed, broker not found in current topology.", brokerId);
            return false;
        }
        if (clusterMessageDispatcher.unicast(target, message)) {
            return true;
        }
        // 首次发送失败（常见原因：对端拓扑视图尚未收敛、拿到的 ClusterNode 已失效），
        // 重新读取当前拓扑节点再发一次；刷新后节点通常已恢复可见。
        ClusterNode refreshed = findNode(brokerId);
        if (refreshed != null && clusterMessageDispatcher.unicast(refreshed, message)) {
            return true;
        }
        log.error("[ClusterMsg] unicast to {} failed after retry, message dropped.", brokerId);
        return false;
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

    public static String getLocalBrokerId() {
        return localBrokerId;
    }

    // 阶段 2：10 个缓存 getter 保留在门面，委托给 ClusterCacheRegistry，外部调用方零改动
    public static IgniteCache<String, SessionState> getSessionCache() {
        return ClusterCacheRegistry.getSessionCache();
    }

    public static IgniteCache<String, Subscription> getSubscriptionCache() {
        return ClusterCacheRegistry.getSubscriptionCache();
    }

    public static IgniteCache<String, Set<String>> getSubscriptionIndexCache() {
        return ClusterCacheRegistry.getSubscriptionIndexCache();
    }

    public static IgniteCache<String, Set<String>> getSubscriptionBrokerIndexCache() {
        return ClusterCacheRegistry.getSubscriptionBrokerIndexCache();
    }

    public static IgniteCache<String, Message> getRetainCache() {
        return ClusterCacheRegistry.getRetainCache();
    }

    public static IgniteCache<String, Message> getWillCache() {
        return ClusterCacheRegistry.getWillCache();
    }

    public static IgniteCache<String, List<Message>> getOfflineMsgCache() {
        return ClusterCacheRegistry.getOfflineMsgCache();
    }

    public static IgniteCache<String, ScheduleTask> getScheduleTaskCache() {
        return ClusterCacheRegistry.getScheduleTaskCache();
    }

    public static boolean isClusterEnabled() {
        return CLUSTER != null && ClusterCacheRegistry.getSessionCache() != null;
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

    // 阶段 3：session CRUD 与节点清理已搬入 SessionClusterStore，门面保留 public 委托，外部调用方零改动
    public static void putSession(String clientId, SessionState sessionState) {
        SessionClusterStore.putSession(clientId, sessionState);
    }

    public static SessionState getSession(String clientId) {
        return SessionClusterStore.getSession(clientId);
    }

    public static void removeSession(String clientId) {
        SessionClusterStore.removeSession(clientId);
    }

    /**
     * 当前集群存活节点的 consistentId 集合，供孤儿任务抢占时判断 owner 是否还在线。
     * 阶段 4：实现委托给 ScheduleTaskSync，门面签名不变（ScheduleTaskScheduler 在用）。
     */
    public static Set<String> aliveBrokerIds() {
        return ScheduleTaskSync.aliveBrokerIds(CLUSTER);
    }

    // 阶段 3：订阅 CRUD 与双索引维护已搬入 SubscriptionClusterStore，门面保留 public 委托，外部调用方零改动
    public static String subscriptionKey(String clientId, String topic) {
        return SubscriptionClusterStore.subscriptionKey(clientId, topic);
    }

    public static void putSubscription(String clientId, Subscription subscription) {
        SubscriptionClusterStore.putSubscription(clientId, subscription);
    }

    public static void removeSubscription(String clientId, String topic) {
        SubscriptionClusterStore.removeSubscription(clientId, topic);
    }

    public static void clearSubscriptionsOfClient(String clientId) {
        SubscriptionClusterStore.clearSubscriptionsOfClient(clientId);
    }

    public static Set<Subscription> getSubscriptionsOfClient(String clientId) {
        return SubscriptionClusterStore.getSubscriptionsOfClient(clientId);
    }

    public static Subscription getOneSubscriptionOfClient(String clientId, String topic) {
        return SubscriptionClusterStore.getOneSubscriptionOfClient(clientId, topic);
    }

}
