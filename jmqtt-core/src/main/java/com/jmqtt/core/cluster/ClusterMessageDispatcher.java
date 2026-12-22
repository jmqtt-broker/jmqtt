package com.jmqtt.core.cluster;

import com.jmqtt.core.cluster.handler.*;
import com.jmqtt.core.cluster.record.ClusterMessage;
import com.jmqtt.core.common.Control;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.cluster.ClusterGroup;
import org.apache.ignite.cluster.ClusterNode;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
public class ClusterMessageDispatcher implements Control {

    private final Ignite ignite;
    private final String localBrokerId;

    @Getter
    private final boolean isKeeper;

    private final ExecutorService clusterMessageExecutor = Executors.newVirtualThreadPerTaskExecutor();

    private final Map<ClusterMessage.EventType, ClusterMessageHandler<?>> handlers = new HashMap<>();

    public ClusterMessageDispatcher(Ignite ignite, String localBrokerId, boolean isKeeper) {
        this.ignite = ignite;
        this.localBrokerId = localBrokerId;
        this.isKeeper = isKeeper;
    }

    public void registerHandler() {
        registerHandler(PublishMessageHandler.of());
        registerHandler(ClientDisconnectHandler.of());
    }

    private void registerHandler(ClusterMessageHandler<?> handler) {
        handlers.put(handler.getType(), handler);
    }

    private void registerBroadcastListener() {
        ignite.message().localListen(JmqttCluster.BROADCAST_TOPIC, (node, msg) -> {
            handleMessage(msg);
            return true;
        });
    }

    private void registerKeeperBroadcastListener() {
        ignite.message().localListen(JmqttCluster.KEEPER_BROADCAST_TOPIC, (node, msg) -> {
            handleMessage(msg);
            return true;
        });
    }

    private void handleMessage(Object raw) {
        if (!(raw instanceof ClusterMessage<?> msg)) {
            return;
        }
        if (localBrokerId.equals(msg.getBrokerId())) {
            return;
        }
        ClusterMessageHandler<?> handler = handlers.get(msg.getEventType());
        if (handler != null) {
            clusterMessageExecutor.submit(() -> handler.handle((ClusterMessage) msg));
        }
    }

    public void broadcast(ClusterMessage<?> message) {
        ClusterGroup group = ignite.cluster().forRemotes();
        ignite.message(group).send(JmqttCluster.BROADCAST_TOPIC, message);
    }

    public void broadcastToKeeper(ClusterMessage<?> message) {
        ClusterGroup group = ignite.cluster().forPredicate(n -> {
            Object role = n.attribute("jmqtt.role");
            return role != null && ClusterConfig.Role.keeper.name().equals(role);
        });
        ignite.message(group).send(JmqttCluster.KEEPER_BROADCAST_TOPIC, message);
    }

    /**
     * 向指定节点单播消息。
     *
     * @return 发送成功返回 true；Ignite 网络层发送失败返回 false，由上层决定是否重试。
     *         注意：异常在此处就地 log.error，不再向上抛给 MessageDispatcher.handleRoute
     *         被吞成一条无差别的 WARN。
     */
    public boolean unicast(ClusterNode target, ClusterMessage<?> message) {
        try {
            // 用 consistentId 而非 node id 选目标节点：node id 在节点重启后会变，
            // 若 findNode 拿到的是正在离开/刚重启的节点对象，forNodeId(oldId) 会静默发不到。
            ClusterGroup group = ignite.cluster().forPredicate(
                    n -> Objects.equals(target.consistentId(), n.consistentId()));
            if (group.nodes().isEmpty()) {
                log.error("[ClusterMsg] unicast target not in current topology, consistentId={}", target.consistentId());
                return false;
            }
            ignite.message(group).send(JmqttCluster.BROADCAST_TOPIC, message);
            return true;
        } catch (Exception e) {
            log.error("[ClusterMsg] unicast send failed, targetNodeId={}, consistentId={}, eventType={}",
                    target.id(), target.consistentId(), message == null ? null : message.getEventType(), e);
            return false;
        }
    }

    @Override
    public void start() {
        registerHandler();
        registerBroadcastListener();
        if (isKeeper) {
            registerKeeperBroadcastListener();
        }
        log.debug("cluster message dispatcher started (Ignite messaging).");
    }

    @Override
    public void stop() {
        handlers.clear();
        log.info("cluster message dispatcher stopped.");
    }
}
