package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.model.SessionState;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;

import java.util.ArrayList;
import java.util.List;

/**
 * 阶段 3：会话（Session）集群存储的物理实现。
 * 从 JmqttCluster 搬入，方法体逐字保留；门面 JmqttCluster 保留同名 public 委托，外部调用方零改动。
 */
@Slf4j
public final class SessionClusterStore {

    private SessionClusterStore() {
    }

    public static void putSession(String clientId, SessionState sessionState) {
        if (ClusterCacheRegistry.getSessionCache() != null && clientId != null && sessionState != null) {
            try {
                ClusterCacheRegistry.getSessionCache().put(clientId, sessionState);
            } catch (Exception e) {
                log.debug("putSession to cluster cache failed, clientId={}", clientId, e);
            }
        }
    }

    public static SessionState getSession(String clientId) {
        if (ClusterCacheRegistry.getSessionCache() == null || clientId == null) {
            return null;
        }
        try {
            return ClusterCacheRegistry.getSessionCache().get(clientId);
        } catch (Exception e) {
            log.debug("getSession from cluster cache failed, clientId={}", clientId, e);
            return null;
        }
    }

    public static void removeSession(String clientId) {
        if (ClusterCacheRegistry.getSessionCache() != null && clientId != null) {
            try {
                ClusterCacheRegistry.getSessionCache().remove(clientId);
            } catch (Exception e) {
                log.debug("removeSession from cluster cache failed, clientId={}", clientId, e);
            }
        }
    }

    /**
     * 节点离开时清理该节点名下的所有会话。
     * 由 JmqttCluster 门面的 DiscoveryEvent 监听调用（原为门面 private 方法）。
     */
    public static void cleanupSessionsOfNode(String brokerId) {
        if (ClusterCacheRegistry.getSessionCache() == null || brokerId == null) {
            return;
        }
        try (QueryCursor<javax.cache.Cache.Entry<String, SessionState>> cur = ClusterCacheRegistry.getSessionCache().query(new ScanQuery<>(
                (key, value) -> brokerId.equals(value.getBrokerId())
        ))) {
            List<String> toRemove = new ArrayList<>();
            for (javax.cache.Cache.Entry<String, SessionState> e : cur) {
                toRemove.add(e.getKey());
            }
            for (String k : toRemove) {
                ClusterCacheRegistry.getSessionCache().remove(k);
            }
            log.info("Cleaned up {} sessions for departed node: {}", toRemove.size(), brokerId);
        } catch (Exception e) {
            log.debug("Failed to cleanup sessions for departed node: {}", brokerId, e);
        }
    }
}
