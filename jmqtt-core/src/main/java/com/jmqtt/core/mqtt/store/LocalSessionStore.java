package com.jmqtt.core.mqtt.store;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.map.MapUtil;
import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Getter
public class LocalSessionStore implements SessionStore {

    private final SubscriptionMatcher subscriptionMatcher;
    /** 构造期兜底值；运行时优先从集群全局配置动态读取，见 getMaxOfflineMsgNum() */
    private long maxOfflineMsgNum;

    private final Map<String, SessionState> sessionCache = new ConcurrentHashMap<>(512);

    private final Map<String, ConcurrentHashMap<Integer, Message>> inboundCache = new ConcurrentHashMap<>(128);
    private final Map<String, ConcurrentHashMap<Integer, Message>> outboundCache = new ConcurrentHashMap<>(128);
    private final Map<String, ConcurrentHashMap<Integer, Object>> outboundSecCache = new ConcurrentHashMap<>(128);

    public LocalSessionStore(SubscriptionMatcher subscriptionMatcher, long maxOfflineMsgNum) {
        this.subscriptionMatcher = subscriptionMatcher;
        this.maxOfflineMsgNum = maxOfflineMsgNum;
    }

    /** 运行时从集群全局配置动态读取，构造值仅作兜底 */
    public long getMaxOfflineMsgNum() {
        try {
            var config = com.jmqtt.core.mqtt.JmqttContext.getJmqttConfig();
            if (config != null && config.getBroker() != null && config.getBroker().getMaxOfflineMsgNum() != null) {
                return config.getBroker().getMaxOfflineMsgNum();
            }
        } catch (Exception ignored) {
        }
        return maxOfflineMsgNum;
    }

    public void setMaxOfflineMsgNum(long maxOfflineMsgNum) {
        this.maxOfflineMsgNum = maxOfflineMsgNum;
    }

    @Override
    public SessionState getSession(String clientId) {
        if (StrUtil.isBlank(clientId)) {
            return null;
        }
        SessionState s = sessionCache.get(clientId);
        if (s == null) {
            s = JmqttCluster.getSession(clientId);
            if (s != null) {
                sessionCache.put(clientId, s);
            }
        }
        if (s == null) {
            s = new SessionState(clientId, SessionState.StateEnum.NEVER_CONNECTED);
        }
        return s;
    }

    @Override
    public boolean storeSession(SessionState sessionState) {
        String clientId = sessionState.getClientId();
        sessionCache.put(clientId, sessionState);
        JmqttCluster.putSession(clientId, sessionState);
        return true;
    }

    @Override
    public void clearLocalSessionCache(String clientId) {
        sessionCache.remove(clientId);
    }

    @Override
    public boolean storeSubscription(Subscription subscription) {
        String clientId = subscription.getClientId();
        JmqttCluster.putSubscription(clientId, subscription);
        return true;
    }

    @Override
    public boolean delSubscription(String clientId, String topic) {
        JmqttCluster.removeSubscription(clientId, topic);
        return true;
    }

    @Override
    public boolean clearSubscription(String clientId) {
        JmqttCluster.clearSubscriptionsOfClient(clientId);
        return true;
    }

    @Override
    public Set<Subscription> getSubscriptions(String clientId) {
        Set<Subscription> clusterResult = JmqttCluster.getSubscriptionsOfClient(clientId);
        return clusterResult != null ? clusterResult : Collections.emptySet();
    }

    @Override
    public Subscription getOneSubscription(String clientId, String topic) {
        return JmqttCluster.getOneSubscriptionOfClient(clientId, topic);
    }

    @Override
    public Set<Subscription> getAllSubscription() {
        Set<Subscription> result = new HashSet<>();
        IgniteCache<String, Subscription> cache = JmqttCluster.getSubscriptionCache();
        if (cache == null) {
            return result;
        }
        try (var cur = cache.query(new org.apache.ignite.cache.query.ScanQuery<String, Subscription>())) {
            for (javax.cache.Cache.Entry<String, Subscription> e : cur) {
                Subscription sub = e.getValue();
                if (sub != null) {
                    result.add(sub);
                }
            }
        } catch (Exception ex) {
            log.warn("getAllSubscription failed", ex);
        }
        return result;
    }

    @Override
    public boolean cacheInboundMsg(String clientId, Message message) {
        ConcurrentHashMap<Integer, Message> v = inboundCache.get(clientId);
        if (v == null) {
            synchronized (inboundCache) {
                v = inboundCache.computeIfAbsent(clientId, k -> MapUtil.newConcurrentHashMap(128));
            }
        }
        v.put(message.getMsgId(), message);
        return true;
    }

    @Override
    public boolean existInboundMsg(String clientId, Integer msgId) {
        ConcurrentHashMap<Integer, Message> v = inboundCache.get(clientId);
        if (v != null) {
            return v.containsKey(msgId);
        }
        return false;
    }

    @Override
    public Message releaseInboundMsg(String clientId, Integer msgId) {
        ConcurrentHashMap<Integer, Message> v = inboundCache.get(clientId);
        if (msgId == null) {
            if (v != null) {
                v.clear();
                inboundCache.remove(clientId);
            }
            return null;
        } else {
            if (v == null) {
                log.debug("inflow message cache does not exist. client: {}", clientId);
                return null;
            }
            return v.remove(msgId);
        }
    }

    @Override
    public Collection<Message> getAllInboundMsg(String clientId) {
        ConcurrentHashMap<Integer, Message> v = inboundCache.get(clientId);
        if (v == null || v.isEmpty()) {
            return List.of();
        }
        return v.values();
    }

    @Override
    public boolean cacheOutboundMsg(String clientId, Message message) {
        ConcurrentHashMap<Integer, Message> v = outboundCache.get(clientId);
        if (v == null) {
            synchronized (outboundCache) {
                v = outboundCache.computeIfAbsent(clientId, k -> MapUtil.newConcurrentHashMap(128));
            }
        }
        v.put(message.getMsgId(), message);
        return true;
    }

    @Override
    public Collection<Message> getAllOutboundMsg(String clientId) {
        ConcurrentHashMap<Integer, Message> v = outboundCache.get(clientId);
        if (v == null || v.isEmpty()) {
            return List.of();
        }
        return v.values();
    }

    @Override
    public Message releaseOutboundMsg(String clientId, Integer msgId) {
        ConcurrentHashMap<Integer, Message> v = outboundCache.get(clientId);
        if (msgId == null) {
            if (v != null) {
                v.clear();
                outboundCache.remove(clientId);
            }
            return null;
        } else {
            if (v == null) {
                log.debug("outflow message cache does not exist. client: {}", clientId);
                return null;
            } else {
                Message removed = v.remove(msgId);
                if (removed == null) {
                    log.debug("outflow message: [{}] not found for client: {}", msgId, clientId);
                }
                return removed;
            }
        }
    }

    @Override
    public boolean cacheOutboundSecMsgId(String clientId, int msgId) {
        ConcurrentHashMap<Integer, Object> v = outboundSecCache.get(clientId);
        if (v == null) {
            synchronized (outboundSecCache) {
                v = outboundSecCache.computeIfAbsent(clientId, k -> MapUtil.newConcurrentHashMap(128));
            }
        }
        v.put(msgId, 1);
        return true;
    }

    @Override
    public boolean releaseOutboundSecMsgId(String clientId, Integer msgId) {
        ConcurrentHashMap<Integer, Object> v = outboundSecCache.get(clientId);
        if (msgId == null) {
            if (v != null) {
                v.clear();
                outboundSecCache.remove(clientId);
            }
            return true;
        } else {
            if (v == null) {
                log.debug("outflow sec cache does not exist. client: {}", clientId);
                return false;
            }
            Object os = v.remove(msgId);
            return os != null;
        }
    }

    @Override
    public List<Integer> getAllOutboundSecMsgId(String clientId) {
        ConcurrentHashMap<Integer, Object> v = outboundSecCache.get(clientId);
        if (v == null) {
            return List.of();
        }
        return CollUtil.newArrayList(v.keys());
    }

    private static final String OFFLINE_OPT_KEY = "__sub_opt__";

    @Override
    public boolean storeOfflineMsg(String clientId, Message message, SubscriptionOption option) {
        IgniteCache<String, List<Message>> cache = JmqttCluster.getOfflineMsgCache();
        if (cache == null) {
            return false;
        }
        try {
            Message msgCopy = message.copy();
            if (option != null) {
                msgCopy.putHeader(OFFLINE_OPT_KEY, option);
            }
            List<Message> existing = cache.get(clientId);
            List<Message> newList;
            if (existing == null) {
                newList = new ArrayList<>();
            } else {
                newList = new ArrayList<>(existing);
            }
            newList.add(msgCopy);
            while (newList.size() > getMaxOfflineMsgNum()) {
                newList.remove(0);
            }
            cache.put(clientId, newList);
            return true;
        } catch (Exception e) {
            log.warn("storeOfflineMsg failed, clientId={}", clientId, e);
            return false;
        }
    }

    @Override
    public Collection<Message> getOfflineBatch(String clientId, int offset, int limit) {
        IgniteCache<String, List<Message>> cache = JmqttCluster.getOfflineMsgCache();
        if (cache == null) {
            return Collections.emptyList();
        }
        try {
            // 真分页：EntryProcessor 在缓存主键节点上切片，只把当前页传回调用方，
            // 不再每次都把整条 List 反序列化拉到本地再 subList（offset/limit 走 args 避免 lambda 捕获）。
            List<Message> page = cache.invoke(clientId, (entry, args) -> {
                List<Message> all = entry.getValue();
                int off = (Integer) args[0];
                int lim = (Integer) args[1];
                if (all == null || all.isEmpty() || off >= all.size()) {
                    return Collections.emptyList();
                }
                int end = Math.min(off + lim, all.size());
                return new ArrayList<>(all.subList(off, end));
            }, offset, limit);
            return page == null ? Collections.emptyList() : page;
        } catch (Exception e) {
            log.warn("getOfflineBatch failed, clientId={}", clientId, e);
            return Collections.emptyList();
        }
    }

    @Override
    public boolean clearOfflineMsg(String clientId) {
        IgniteCache<String, List<Message>> cache = JmqttCluster.getOfflineMsgCache();
        if (cache == null) {
            return false;
        }
        try {
            cache.remove(clientId);
            return true;
        } catch (Exception e) {
            log.debug("clearOfflineMsg failed, clientId={}", clientId, e);
            return false;
        }
    }

}
