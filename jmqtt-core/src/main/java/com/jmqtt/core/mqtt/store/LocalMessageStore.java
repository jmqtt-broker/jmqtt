package com.jmqtt.core.mqtt.store;

import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

@Slf4j
public class LocalMessageStore implements MessageStore {

    public LocalMessageStore() {
    }

    public void drainAndFlushAll() {
        log.info("LocalMessageStore drain complete (no-op, Ignite handles persistence).");
    }

    @Override
    public boolean storeWillMessage(Message message) {
        IgniteCache<String, Message> cache = JmqttCluster.getWillCache();
        if (cache == null) {
            return false;
        }
        try {
            cache.put(message.getClientId(), message);
            return true;
        } catch (Exception e) {
            log.warn("storeWillMessage failed, clientId={}", message.getClientId(), e);
            return false;
        }
    }

    @Override
    public void storeWillMessageLocalOnlyAsync(Message message) {
        storeWillMessage(message);
    }

    @Override
    public boolean clearWillMessage(String clientId) {
        IgniteCache<String, Message> cache = JmqttCluster.getWillCache();
        if (cache == null) {
            return false;
        }
        try {
            cache.remove(clientId);
            return true;
        } catch (Exception e) {
            log.warn("clearWillMessage failed, clientId={}", clientId, e);
            return false;
        }
    }

    @Override
    public void clearWillMessageLocalOnlyAsync(String clientId) {
        clearWillMessage(clientId);
    }

    @Override
    public Message getWillMessage(String clientId) {
        IgniteCache<String, Message> cache = JmqttCluster.getWillCache();
        if (cache == null) {
            return null;
        }
        try {
            return cache.get(clientId);
        } catch (Exception e) {
            log.warn("getWillMessage failed, clientId={}", clientId, e);
            return null;
        }
    }

    @Override
    public boolean storeRetainMessage(String topic, Message message) {
        IgniteCache<String, Message> cache = JmqttCluster.getRetainCache();
        if (cache == null) {
            return false;
        }
        try {
            cache.put(topic, message);
            return true;
        } catch (Exception e) {
            log.warn("storeRetainMessage failed, topic={}", topic, e);
            return false;
        }
    }

    @Override
    public boolean clearRetainMessage(String topic) {
        IgniteCache<String, Message> cache = JmqttCluster.getRetainCache();
        if (cache == null) {
            return false;
        }
        try {
            cache.remove(topic);
            return true;
        } catch (Exception e) {
            log.warn("clearRetainMessage failed, topic={}", topic, e);
            return false;
        }
    }

    @Override
    public void storeRetainMessageLocalOnlyAsync(String topic, Message message) {
        storeRetainMessage(topic, message);
    }

    @Override
    public void clearRetainMessageLocalOnlyAsync(String topic) {
        clearRetainMessage(topic);
    }

    @Override
    public Collection<Message> getAllRetainMsg() {
        IgniteCache<String, Message> cache = JmqttCluster.getRetainCache();
        if (cache == null) {
            return new ArrayList<>();
        }
        List<Message> result = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, Message>> cur = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, Message> e : cur) {
                Message v = e.getValue();
                if (v != null) {
                    result.add(v);
                }
            }
        } catch (Exception ex) {
            log.warn("getAllRetainMsg failed", ex);
        }
        return result;
    }

    @Override
    public Collection<Message> getRetainMsg(String topic) {
        IgniteCache<String, Message> cache = JmqttCluster.getRetainCache();
        if (cache == null) {
            return new ArrayList<>();
        }
        List<Message> result = new ArrayList<>();
        try {
            if (topic.contains("+") || topic.contains("#")) {
                try (QueryCursor<javax.cache.Cache.Entry<String, Message>> cur = cache.query(
                        new ScanQuery<>((key, value) -> topicMatches(key, topic)))) {
                    for (javax.cache.Cache.Entry<String, Message> e : cur) {
                        Message v = e.getValue();
                        if (v != null) {
                            result.add(v);
                        }
                    }
                }
            } else {
                Message v = cache.get(topic);
                if (v != null) {
                    result.add(v);
                }
            }
        } catch (Exception ex) {
            log.warn("getRetainMsg failed, topic={}", topic, ex);
        }
        return result;
    }

    private static boolean topicMatches(String actual, String filter) {
        String[] a = actual.split("/");
        String[] f = filter.split("/");
        int ai = 0, fi = 0;
        while (fi < f.length) {
            String fp = f[fi];
            if ("#".equals(fp)) {
                return fi == f.length - 1;
            }
            if (ai >= a.length) {
                return false;
            }
            if ("+".equals(fp)) {
                ai++;
                fi++;
            } else if (!fp.equals(a[ai])) {
                return false;
            } else {
                ai++;
                fi++;
            }
        }
        return ai == a.length;
    }
}
