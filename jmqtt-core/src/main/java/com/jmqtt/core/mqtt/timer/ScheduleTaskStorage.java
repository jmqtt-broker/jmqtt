package com.jmqtt.core.mqtt.timer;

import java.util.Collection;

public interface ScheduleTaskStorage {

    void save(ScheduleTask task);

    ScheduleTask get(String timerId);

    Collection<ScheduleTask> loadAll();

    Collection<ScheduleTask> loadExpired();

    void remove(String timerId);

    void updateExpireAt(String timerId, long expireAt);

    /**
     * CAS 抢占任务归属：仅当任务当前的 owner 等于 expectedOwner 时，
     * 才把 owner 改为 newOwner。集群中所有存活节点竞争，只有一个成功。
     *
     * @return true 表示抢占成功
     */
    boolean claimOwner(String timerId, String expectedOwner, String newOwner);
}
