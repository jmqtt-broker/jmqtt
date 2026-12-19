package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.timer.ScheduleTask;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.cache.CacheEntryEventSerializableFilter;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;

import javax.cache.event.CacheEntryEvent;
import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 阶段 4：定时任务变更的持续查询（CQ）与 owner 宕机抢占。
 * 从 JmqttCluster 搬入，事件处理逻辑逐字保留。
 *
 * <p>职责：
 * <ul>
 *   <li>注册 scheduleTaskCache CQ：CREATED/UPDATED 且 owner 是本节点 → 本地调度；
 *       REMOVED → 所有节点清本地 Timeout（跨节点 cancel 的关键）。</li>
 *   <li>owner 宕机时把该节点名下任务 CAS 抢占过来交给本节点执行。</li>
 *   <li>提供当前集群存活节点集合，供孤儿任务抢占判断 owner 是否在线。</li>
 * </ul>
 *
 * <p>localListener 内只做本地内存操作（scheduleIfOwned / cancelLocal），绝不写缓存，
 * 否则 UPDATED → listener → save → UPDATED 无限循环。
 */
@Slf4j
public final class ScheduleTaskSync {

    /** 定时任务变更持续查询游标，owner 宕机抢占后驱动新 owner 接管 */
    private static volatile QueryCursor<javax.cache.Cache.Entry<String, ScheduleTask>> scheduleTaskQueryCursor;

    private ScheduleTaskSync() {
    }

    public static void start(Ignite cluster, String selfBrokerId) {
        registerScheduleTaskCacheListener(cluster, selfBrokerId);
    }

    public static void close() {
        if (scheduleTaskQueryCursor != null) {
            try {
                scheduleTaskQueryCursor.close();
            } catch (Exception e) {
                log.debug("close schedule task query cursor failed", e);
            }
            scheduleTaskQueryCursor = null;
        }
    }

    private static void registerScheduleTaskCacheListener(Ignite cluster, String selfBrokerId) {
        if (ClusterCacheRegistry.getScheduleTaskCache() == null || cluster == null) return;
        // remoteFilter 会被序列化到远端执行，用入参的局部变量快照（String 可序列化）
        final String filterBrokerId = selfBrokerId;
        ContinuousQuery<String, ScheduleTask> q = new ContinuousQuery<>();
        q.setRemoteFilter((CacheEntryEventSerializableFilter<String, ScheduleTask>) event -> {
            javax.cache.event.EventType type = event.getEventType();
            if (type == javax.cache.event.EventType.REMOVED) {
                return true;   // 删除事件推给所有节点，清本地 Timeout
            }
            ScheduleTask t = event.getValue();
            return t != null && filterBrokerId.equals(t.getOwnerBrokerId());
        });
        q.setLocalListener(events -> {
            for (CacheEntryEvent<? extends String, ? extends ScheduleTask> ev : events) {
                String timerId = ev.getKey();
                javax.cache.event.EventType type = ev.getEventType();
                try {
                    if (type == javax.cache.event.EventType.REMOVED) {
                        TimerUtil.getScheduler().cancelLocal(timerId);
                    } else if (type == javax.cache.event.EventType.CREATED
                            || type == javax.cache.event.EventType.UPDATED) {
                        TimerUtil.getScheduler().scheduleIfOwned(ev.getValue());
                    }
                } catch (Exception e) {
                    log.warn("[TaskSync] local listener failed, timerId={}, type={}", timerId, type, e);
                }
            }
        });
        scheduleTaskQueryCursor = ClusterCacheRegistry.getScheduleTaskCache().query(q);
    }

    /**
     * owner 宕机时，把该节点名下所有任务 CAS 抢占过来交给本节点执行。
     * 所有存活节点都会收到 NODE_LEFT 事件并竞争，invoke 原子性保证只有一个抢到。
     * 抢占成功后改 owner 触发 UPDATED 事件，由 CQ 驱动新 owner 的 scheduleIfOwned 调度。
     */
    public static void reassignTasksOfNode(Ignite cluster, String selfBrokerId, String deadBrokerId) {
        if (cluster == null || ClusterCacheRegistry.getScheduleTaskCache() == null || deadBrokerId == null) return;
        try (QueryCursor<javax.cache.Cache.Entry<String, ScheduleTask>> cur = ClusterCacheRegistry.getScheduleTaskCache().query(
                new ScanQuery<>((key, value) -> value != null && deadBrokerId.equals(value.getOwnerBrokerId())))) {
            for (javax.cache.Cache.Entry<String, ScheduleTask> e : cur) {
                try {
                    Boolean won = ClusterCacheRegistry.getScheduleTaskCache().invoke(e.getKey(), (entry, args) -> {
                        ScheduleTask t = entry.getValue();
                        if (t == null || !deadBrokerId.equals(t.getOwnerBrokerId())) {
                            return false;
                        }
                        t.setOwnerBrokerId((String) args[0]);
                        entry.setValue(t);
                        return true;
                    }, selfBrokerId);
                    if (Boolean.TRUE.equals(won)) {
                        log.info("[TaskReassign] took over task {} from dead node {}", e.getKey(), deadBrokerId);
                    }
                } catch (Exception ex) {
                    log.warn("[TaskReassign] claim task {} failed", e.getKey(), ex);
                }
            }
        } catch (Throwable t) {
            // shutdown 期间 Ignite 已关闭会抛异常，用 Throwable 兜底
            log.debug("[TaskReassign] reassign tasks of {} failed", deadBrokerId, t);
        }
    }

    /**
     * 当前集群存活节点的 consistentId 集合，供孤儿任务抢占时判断 owner 是否还在线
     */
    public static Set<String> aliveBrokerIds(Ignite cluster) {
        if (cluster == null) {
            return Collections.emptySet();
        }
        try {
            return cluster.cluster().nodes().stream()
                    .map(n -> String.valueOf(n.consistentId()))
                    .collect(Collectors.toSet());
        } catch (Throwable t) {
            log.warn("[TaskOwnership] read alive nodes failed", t);
            return Collections.emptySet();
        }
    }
}
