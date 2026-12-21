package com.jmqtt.core.mqtt.timer;

import com.jmqtt.core.cluster.JmqttCluster;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

@Slf4j
public class LocalDBScheduleTaskStorage implements ScheduleTaskStorage {

    @Override
    public void save(ScheduleTask task) {
        IgniteCache<String, ScheduleTask> cache = JmqttCluster.getScheduleTaskCache();
        if (cache == null || task == null) {
            return;
        }
        try {
            cache.put(task.getTimerId(), task);
        } catch (Exception e) {
            log.debug("save scheduleTask failed, timerId={}", task.getTimerId(), e);
        }
    }

    @Override
    public ScheduleTask get(String timerId) {
        IgniteCache<String, ScheduleTask> cache = JmqttCluster.getScheduleTaskCache();
        if (cache == null) {
            return null;
        }
        try {
            return cache.get(timerId);
        } catch (Exception e) {
            log.warn("get scheduleTask failed, timerId={}", timerId, e);
            return null;
        }
    }

    @Override
    public Collection<ScheduleTask> loadAll() {
        IgniteCache<String, ScheduleTask> cache = JmqttCluster.getScheduleTaskCache();
        if (cache == null) {
            return Collections.emptyList();
        }
        List<ScheduleTask> result = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, ScheduleTask>> cur = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, ScheduleTask> e : cur) {
                ScheduleTask v = e.getValue();
                if (v != null) {
                    result.add(v);
                }
            }
        } catch (Exception e) {
            log.warn("loadAll scheduleTask failed", e);
        }
        return result;
    }

    @Override
    public Collection<ScheduleTask> loadExpired() {
        long now = System.currentTimeMillis() / 1000L;
        IgniteCache<String, ScheduleTask> cache = JmqttCluster.getScheduleTaskCache();
        if (cache == null) {
            return Collections.emptyList();
        }
        List<ScheduleTask> result = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, ScheduleTask>> cur = cache.query(
                new ScanQuery<>((key, value) -> {
                    ScheduleTask v = value;
                    return v != null && v.getExpireAt() != null && v.getExpireAt() <= now;
                }))) {
            for (javax.cache.Cache.Entry<String, ScheduleTask> e : cur) {
                ScheduleTask v = e.getValue();
                if (v != null) {
                    result.add(v);
                }
            }
        } catch (Exception ex) {
            log.warn("loadExpired scheduleTask failed", ex);
        }
        return result;
    }

    @Override
    public void remove(String timerId) {
        IgniteCache<String, ScheduleTask> cache = JmqttCluster.getScheduleTaskCache();
        if (cache == null) {
            return;
        }
        try {
            cache.remove(timerId);
        } catch (Exception e) {
            log.warn("remove scheduleTask failed, timerId={}", timerId, e);
        }
    }

    @Override
    public void updateExpireAt(String timerId, long expireAt) {
        ScheduleTask task = get(timerId);
        if (task != null) {
            task.setExpireAt(expireAt);
            save(task);
        }
    }

    @Override
    public boolean claimOwner(String timerId, String expectedOwner, String newOwner) {
        IgniteCache<String, ScheduleTask> cache = JmqttCluster.getScheduleTaskCache();
        if (cache == null || timerId == null) {
            return false;
        }
        try {
            // invoke 在主键节点原子执行：只有一个竞争节点能读出 owner==expectedOwner 并改写。
            // expectedOwner/newOwner 通过 args 传入，避免 lambda 捕获外部非序列化变量。
            return Boolean.TRUE.equals(cache.invoke(timerId, (entry, args) -> {
                ScheduleTask t = entry.getValue();
                if (t == null) {
                    return false;
                }
                String exp = (String) args[0];
                String cur = t.getOwnerBrokerId();
                if (exp == null ? cur != null : !exp.equals(cur)) {
                    return false;
                }
                t.setOwnerBrokerId((String) args[1]);
                entry.setValue(t);
                return true;
            }, expectedOwner, newOwner));
        } catch (Exception e) {
            log.warn("claimOwner scheduleTask failed, timerId={}", timerId, e);
            return false;
        }
    }
}
