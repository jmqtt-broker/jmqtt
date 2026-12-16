package com.jmqtt.core.cluster;

import com.jmqtt.core.cluster.handler.*;
import com.jmqtt.core.common.Control;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.cluster.ClusterGroup;
import org.apache.ignite.cluster.ClusterNode;

import java.util.HashMap;
import java.util.Map;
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
        if (!(raw instanceof ClusterMessage<?> msg)) return;
        if (localBrokerId.equals(msg.getBrokerId())) return;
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

    public void unicast(ClusterNode target, ClusterMessage<?> message) {
        ClusterGroup group = ignite.cluster().forNodeId(target.id());
        ignite.message(group).send(JmqttCluster.BROADCAST_TOPIC, message);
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
