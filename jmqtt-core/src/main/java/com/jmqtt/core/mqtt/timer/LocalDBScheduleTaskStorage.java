package com.jmqtt.core.mqtt.timer;

import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.store.persist.po.ScheduleTask;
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
            log.warn("save scheduleTask failed, timerId={}", task.getTimerId(), e);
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
}
