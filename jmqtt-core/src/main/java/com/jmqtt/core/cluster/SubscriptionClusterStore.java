package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.model.Subscription;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 阶段 3：订阅集群存储的物理实现。
 * 从 JmqttCluster 搬入，方法体逐字保留；门面 JmqttCluster 保留同名 public 委托，外部调用方零改动。
 * 职责：订阅 CRUD + 双索引（clientId→topics、brokerId→clientIds）维护 + 节点离开清理。
 */
@Slf4j
public final class SubscriptionClusterStore {

    private SubscriptionClusterStore() {
    }

    public static String subscriptionKey(String clientId, String topic) {
        return clientId + ":" + topic;
    }

    public static void putSubscription(String clientId, Subscription subscription) {
        if (JmqttCluster.isClusterEnabled() && ClusterCacheRegistry.getSubscriptionCache() != null && clientId != null && subscription != null) {
            try {
                ClusterCacheRegistry.getSubscriptionCache().put(subscriptionKey(clientId, subscription.getTopic()), subscription);
                if (ClusterCacheRegistry.getSubscriptionIndexCache() != null) {
                    Set<String> topics = ClusterCacheRegistry.getSubscriptionIndexCache().get(clientId);
                    Set<String> newSet = topics != null ? new HashSet<>(topics) : new HashSet<>();
                    newSet.add(subscription.getTopic());
                    ClusterCacheRegistry.getSubscriptionIndexCache().put(clientId, newSet);
                }
                if (ClusterCacheRegistry.getSubscriptionBrokerIndexCache() != null && subscription.getBrokerId() != null) {
                    Set<String> ids = ClusterCacheRegistry.getSubscriptionBrokerIndexCache().get(subscription.getBrokerId());
                    Set<String> newIds = ids != null ? new HashSet<>(ids) : new HashSet<>();
                    newIds.add(clientId);
                    ClusterCacheRegistry.getSubscriptionBrokerIndexCache().put(subscription.getBrokerId(), newIds);
                }
            } catch (Exception e) {
                log.debug("putSubscription to cluster cache failed, clientId={}, topic={}", clientId, subscription.getTopic(), e);
            }
        }
    }

    public static void removeSubscription(String clientId, String topic) {
        if (ClusterCacheRegistry.getSubscriptionCache() != null && clientId != null && topic != null) {
            try {
                String key = subscriptionKey(clientId, topic);
                Subscription existing = ClusterCacheRegistry.getSubscriptionCache().get(key);
                ClusterCacheRegistry.getSubscriptionCache().remove(key);
                if (ClusterCacheRegistry.getSubscriptionIndexCache() != null) {
                    Set<String> topics = ClusterCacheRegistry.getSubscriptionIndexCache().get(clientId);
                    if (topics != null) {
                        topics.remove(topic);
                        if (topics.isEmpty()) {
                            ClusterCacheRegistry.getSubscriptionIndexCache().remove(clientId);
                        } else {
                            ClusterCacheRegistry.getSubscriptionIndexCache().put(clientId, topics);
                        }
                    }
                }
                if (existing != null && ClusterCacheRegistry.getSubscriptionBrokerIndexCache() != null && existing.getBrokerId() != null) {
                    Set<String> remaining = ClusterCacheRegistry.getSubscriptionIndexCache() != null ? ClusterCacheRegistry.getSubscriptionIndexCache().get(clientId) : null;
                    if (remaining == null || remaining.isEmpty()) {
                        Set<String> ids = ClusterCacheRegistry.getSubscriptionBrokerIndexCache().get(existing.getBrokerId());
                        if (ids != null) {
                            ids.remove(clientId);
                            if (ids.isEmpty()) {
                                ClusterCacheRegistry.getSubscriptionBrokerIndexCache().remove(existing.getBrokerId());
                            } else {
                                ClusterCacheRegistry.getSubscriptionBrokerIndexCache().put(existing.getBrokerId(), ids);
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
            if (ClusterCacheRegistry.getSubscriptionIndexCache() != null && ClusterCacheRegistry.getSubscriptionCache() != null) {
                Set<String> topics = ClusterCacheRegistry.getSubscriptionIndexCache().getAndRemove(clientId);
                if (topics != null && !topics.isEmpty()) {
                    for (String topic : topics) {
                        ClusterCacheRegistry.getSubscriptionCache().remove(subscriptionKey(clientId, topic));
                    }
                }
            } else if (ClusterCacheRegistry.getSubscriptionCache() != null) {
                try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cur = ClusterCacheRegistry.getSubscriptionCache().query(new ScanQuery<>(
                        (key, value) -> clientId.equals(value.getClientId())
                ))) {
                    List<String> toRemove = new ArrayList<>();
                    for (javax.cache.Cache.Entry<String, Subscription> e : cur) {
                        toRemove.add(e.getKey());
                    }
                    for (String k : toRemove) {
                        ClusterCacheRegistry.getSubscriptionCache().remove(k);
                    }
                }
            }
            if (ClusterCacheRegistry.getSubscriptionBrokerIndexCache() != null) {
                try (QueryCursor<javax.cache.Cache.Entry<String, Set<String>>> cur =
                             ClusterCacheRegistry.getSubscriptionBrokerIndexCache().query(new ScanQuery<>())) {
                    List<String> emptyKeys = new ArrayList<>();
                    for (javax.cache.Cache.Entry<String, Set<String>> entry : cur) {
                        Set<String> ids = entry.getValue();
                        ids.remove(clientId);
                        if (ids.isEmpty()) {
                            emptyKeys.add(entry.getKey());
                        } else {
                            ClusterCacheRegistry.getSubscriptionBrokerIndexCache().put(entry.getKey(), ids);
                        }
                    }
                    for (String k : emptyKeys) {
                        ClusterCacheRegistry.getSubscriptionBrokerIndexCache().remove(k);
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
            if (ClusterCacheRegistry.getSubscriptionIndexCache() != null) {
                Set<String> topics = ClusterCacheRegistry.getSubscriptionIndexCache().get(clientId);
                if (topics != null && !topics.isEmpty()) {
                    Set<Subscription> result = new HashSet<>(topics.size());
                    for (String topic : topics) {
                        Subscription sub = ClusterCacheRegistry.getSubscriptionCache() != null ? ClusterCacheRegistry.getSubscriptionCache().get(subscriptionKey(clientId, topic)) : null;
                        if (sub != null) {
                            result.add(sub);
                        }
                    }
                    return result;
                }
                return new HashSet<>();
            }
            if (ClusterCacheRegistry.getSubscriptionCache() != null) {
                Set<Subscription> result = new HashSet<>();
                try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cur = ClusterCacheRegistry.getSubscriptionCache().query(new ScanQuery<>(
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
        if (ClusterCacheRegistry.getSubscriptionCache() == null || clientId == null || topic == null) {
            return null;
        }
        try {
            return ClusterCacheRegistry.getSubscriptionCache().get(subscriptionKey(clientId, topic));
        } catch (Exception e) {
            log.debug("getOneSubscriptionOfClient from cluster cache failed, clientId={}, topic={}", clientId, topic, e);
            return null;
        }
    }

    /**
     * 节点离开时清理该节点名下的所有订阅（含双索引维护）。
     * 由 JmqttCluster 门面的 DiscoveryEvent 监听调用（原为门面 private 方法）。
     */
    public static void cleanupSubscriptionsOfNode(String brokerId) {
        if (brokerId == null) {
            return;
        }
        try {
            if (ClusterCacheRegistry.getSubscriptionBrokerIndexCache() != null) {
                Set<String> clientIds = ClusterCacheRegistry.getSubscriptionBrokerIndexCache().getAndRemove(brokerId);
                if (clientIds != null && !clientIds.isEmpty()) {
                    int count = 0;
                    for (String clientId : clientIds) {
                        Set<String> topics = ClusterCacheRegistry.getSubscriptionIndexCache() != null ? ClusterCacheRegistry.getSubscriptionIndexCache().getAndRemove(clientId) : null;
                        if (topics != null) {
                            for (String topic : topics) {
                                if (ClusterCacheRegistry.getSubscriptionCache() != null) {
                                    ClusterCacheRegistry.getSubscriptionCache().remove(subscriptionKey(clientId, topic));
                                }
                                count++;
                            }
                        }
                    }
                    log.info("Cleaned up {} subscriptions for departed node: {}", count, brokerId);
                }
            } else if (ClusterCacheRegistry.getSubscriptionCache() != null) {
                try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cur = ClusterCacheRegistry.getSubscriptionCache().query(new ScanQuery<>(
                        (key, value) -> brokerId.equals(value.getBrokerId())
                ))) {
                    List<String> toRemove = new ArrayList<>();
                    for (javax.cache.Cache.Entry<String, Subscription> e : cur) {
                        toRemove.add(e.getKey());
                    }
                    for (String k : toRemove) {
                        ClusterCacheRegistry.getSubscriptionCache().remove(k);
                    }
                }
                log.info("Cleaned up subscriptions for departed node (brokerIndexMap disabled): {}", brokerId);
            }
        } catch (Exception e) {
            log.debug("Failed to cleanup subscriptions for departed node: {}", brokerId, e);
        }
    }
}
