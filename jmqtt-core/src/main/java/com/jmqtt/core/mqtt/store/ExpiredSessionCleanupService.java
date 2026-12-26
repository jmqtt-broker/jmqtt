package com.jmqtt.core.mqtt.store;

import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.helper.ReceiveMaximumManager;
import com.jmqtt.core.mqtt.metrics.MessageMetricsCollector;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.timer.TimerType;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import com.jmqtt.core.netty.session.ClientManager;
import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheEntryProcessor;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;

import javax.cache.processor.MutableEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 过期客户端会话状态判定与残留清理。
 * <p>供控制台「客户端管理」删除单个过期客户端 / 一键清理过期客户端使用，
 * 状态口径与列表展示完全共用，避免两处判定漂移。
 * <p>清理范围：sessionCache、订阅（含双索引与本地订阅树）、离线消息、遗嘱缓存、
 * 本节点内存态会话/在途报文缓存、ReceiveMaximum 配额与 SESSION/WILL 定时任务。
 * 同时清理该客户端的消息/流量统计（客户端维度与订阅维度），节点/集群累计保留。
 */
@Slf4j
public final class ExpiredSessionCleanupService {

    public static final String STATUS_ONLINE = "ONLINE";
    public static final String STATUS_OFFLINE = "OFFLINE";
    public static final String STATUS_EXPIRED = "EXPIRED";

    private ExpiredSessionCleanupService() {
    }

    public static int defaultSessionTimeout() {
        try {
            var broker = JmqttContext.getJmqttConfig().getBroker();
            return broker != null ? broker.getDefaultSessionTimeout() : 0;
        } catch (Exception e) {
            return 0;
        }
    }

    /** 过期时间：优先取会话记录的 expireTime；旧数据缺失时按 offlineTime + 会话超时兜底推算 */
    public static Long resolveExpireTime(SessionState s, int defaultTimeoutSec) {
        if (Boolean.TRUE.equals(s.getCleanStart())) {
            if (s.getExpireTime() != null) return s.getExpireTime();
            return s.getOfflineTime();
        }
        if (s.getExpireTime() != null) {
            return s.getExpireTime();
        }
        Long offlineTime = s.getOfflineTime();
        if (offlineTime == null) {
            return null;
        }
        int timeoutSec = defaultTimeoutSec;
        Map<Integer, Object> props = s.getPropertyMap();
        if (props != null) {
            Object v = props.get(MqttProperties.SESSION_EXPIRY_INTERVAL);
            if (v instanceof Number n) {
                timeoutSec = n.intValue();
            }
        }
        return offlineTime + Math.max(timeoutSec, 0) * 1000L;
    }

    /**
     * 状态判定：
     * - ONLINE 且所属节点仍在集群拓扑中：当前在线；所属节点已离开则为残留 → EXPIRED
     * - cleanStart=true 且已离线：立即过期 → EXPIRED
     * - cleanStart=false：offlineTime + 会话超时得到 expireTime，未到则 OFFLINE，已到则 EXPIRED
     * - NEVER_CONNECTED 等其余情况：EXPIRED
     */
    public static String resolveStatus(SessionState s, Long expireTime, long now) {
        SessionState.StateEnum state = s.getState();
        if (state == SessionState.StateEnum.ONLINE) {
            return isBrokerAlive(s.getBrokerId()) ? STATUS_ONLINE : STATUS_EXPIRED;
        }
        if (Boolean.TRUE.equals(s.getCleanStart())) {
            return STATUS_EXPIRED;
        }
        if (state == SessionState.StateEnum.OFFLINE) {
            return expireTime != null && expireTime <= now ? STATUS_EXPIRED : STATUS_OFFLINE;
        }
        return STATUS_EXPIRED;
    }

    /** 会话所属节点是否仍在当前集群拓扑中；集群不可用时保守返回 true，避免误判在线会话 */
    public static boolean isBrokerAlive(String brokerId) {
        if (StrUtil.isBlank(brokerId)) {
            return false;
        }
        try {
            if (JmqttCluster.getCluster() == null) {
                return true;
            }
            return JmqttCluster.aliveBrokerIds().contains(brokerId);
        } catch (Exception e) {
            log.debug("[SessionCleanup] check alive broker failed, brokerId={}", brokerId, e);
            return true;
        }
    }

    public static boolean isExpired(SessionState s, long now, int defaultTimeoutSec) {
        return STATUS_EXPIRED.equals(resolveStatus(s, resolveExpireTime(s, defaultTimeoutSec), now));
    }

    /**
     * 原子删除单个已过期客户端的会话残留。
     * 通过静态顶层 CacheEntryProcessor 在缓存主键节点判定并删除，避免 cache.remove(key, value)
     * 依赖 SessionState.equals 导致的失败，也防止并发重连时误删新会话。
     *
     * @return true 表示条件删除成功并完成残留清理；false 表示不存在或期间状态已变化
     */
    public static boolean deleteExpiredClient(String clientId) {
        IgniteCache<String, SessionState> cache = JmqttCluster.getSessionCache();
        if (cache == null || clientId == null) {
            return false;
        }
        boolean removed;
        try {
            removed = Boolean.TRUE.equals(cache.invoke(clientId,
                    new ExpiredSessionRemoveProcessor(defaultSessionTimeout(), System.currentTimeMillis())));
        } catch (Exception e) {
            log.warn("[SessionCleanup] remove session failed, clientId={}", clientId, e);
            return false;
        }
        if (!removed) {
            return false;
        }
        cleanupResidualState(clientId);
        log.info("[SessionCleanup] deleted expired session, clientId={}", clientId);
        return true;
    }

    /** 扫描全集群 sessionCache，清理所有已过期客户端，返回实际删除的 clientId 列表 */
    public static List<String> cleanupAllExpired() {
        List<String> deleted = new ArrayList<>();
        IgniteCache<String, SessionState> cache = JmqttCluster.getSessionCache();
        if (cache == null) {
            return deleted;
        }
        long now = System.currentTimeMillis();
        int defaultTimeoutSec = defaultSessionTimeout();
        List<javax.cache.Cache.Entry<String, SessionState>> expired = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, SessionState>> cur = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, SessionState> e : cur) {
                SessionState s = e.getValue();
                if (s != null && isExpired(s, now, defaultTimeoutSec)) {
                    expired.add(e);
                }
            }
        } catch (Exception ex) {
            log.warn("[SessionCleanup] scan sessionCache failed", ex);
            return deleted;
        }
        for (javax.cache.Cache.Entry<String, SessionState> e : expired) {
            String clientId = e.getKey();
            if (deleteExpiredClient(clientId)) {
                deleted.add(clientId);
            }
        }
        if (!deleted.isEmpty()) {
            log.info("[SessionCleanup] cleaned {} expired sessions", deleted.size());
        }
        return deleted;
    }

    /**
     * 无条件强制删除客户端会话（供控制台删除任意状态客户端使用）。
     * 与 deleteExpiredClient 的区别：不校验过期状态，在线客户端由调用方先发送断连。
     * 通过静态顶层 Processor 在主键节点原子删除，避免并发断开回调把状态写回导致删除失败。
     */
    public static boolean deleteClientForce(String clientId) {
        IgniteCache<String, SessionState> cache = JmqttCluster.getSessionCache();
        if (cache == null || StrUtil.isBlank(clientId)) {
            return false;
        }
        boolean removed;
        try {
            removed = Boolean.TRUE.equals(cache.invoke(clientId, new ForceSessionRemoveProcessor()));
        } catch (Exception e) {
            log.warn("[SessionCleanup] force remove session failed, clientId={}", clientId, e);
            return false;
        }
        if (!removed) {
            return false;
        }
        cleanupResidualState(clientId);
        log.info("[SessionCleanup] deleted client session (forced), clientId={}", clientId);
        return true;
    }

    /** 清理会话关联的子资源；单项失败仅告警，不影响其余清理 */
    public static void cleanupResidualState(String clientId) {
        try {
            // 先清客户端消息/流量统计（此时订阅尚在，可精确收集订阅 topic），再清理会话子资源
            safeRun(() -> MessageMetricsCollector.deleteClientMetrics(clientId), "delete client metrics", clientId);
            SessionStore sessionStore = JmqttContext.getSessionStore();
            if (sessionStore != null) {
                // 删除订阅缓存条目会由 CQ 同步各节点本地订阅树，这里再主动清一次本节点订阅树
                safeRun(() -> sessionStore.clearSubscriptionAndSubTree(clientId), "clear subscriptions", clientId);
                safeRun(() -> sessionStore.clearOfflineMsg(clientId), "clear offline messages", clientId);
            }
            MessageStore messageStore = JmqttContext.getMessageStore();
            if (messageStore != null) {
                // 仅删遗嘱缓存，不调用 clearWillAndWillRetain，避免误删客户端发布的 retain 消息
                safeRun(() -> messageStore.clearWillMessage(clientId), "clear will message", clientId);
            }
            cleanupLocalRuntimeState(clientId);
        } catch (Exception e) {
            log.warn("[SessionCleanup] cleanup residual state failed, clientId={}", clientId, e);
        }
    }

    /** 仅清理本节点内存态（在途报文、配额、定时任务、本地 ClientManager），不动订阅/离线消息/遗嘱 */
    public static void cleanupLocalRuntimeState(String clientId) {
        try {
            SessionStore sessionStore = JmqttContext.getSessionStore();
            if (sessionStore != null) {
                safeRun(() -> sessionStore.clearLocalSessionCache(clientId), "clear local session cache", clientId);
                safeRun(() -> sessionStore.releaseInboundMsg(clientId, null), "clear inbound messages", clientId);
                safeRun(() -> sessionStore.releaseOutboundMsg(clientId, null), "clear outbound messages", clientId);
                safeRun(() -> sessionStore.releaseOutboundSecMsgId(clientId, null), "clear outbound sec msg ids", clientId);
            }
            safeRun(() -> ReceiveMaximumManager.destroyInbound(clientId), "destroy inbound quota", clientId);
            safeRun(() -> ReceiveMaximumManager.destroyOutbound(clientId), "destroy outbound quota", clientId);
            safeRun(() -> TimerUtil.cancel(TimerType.SESSION.name() + "_" + clientId), "cancel session timer", clientId);
            safeRun(() -> TimerUtil.cancel(TimerType.WILL.name() + "_" + clientId), "cancel will timer", clientId);
            safeRun(() -> ClientManager.removeClient(clientId), "remove local client", clientId);
        } catch (Exception e) {
            log.warn("[SessionCleanup] cleanup local runtime state failed, clientId={}", clientId, e);
        }
    }

    private static void safeRun(Runnable action, String what, String clientId) {
        try {
            action.run();
        } catch (Exception e) {
            log.warn("[SessionCleanup] {} failed, clientId={}", what, clientId, e);
        }
    }

    /** 静态顶层 EntryProcessor：在主键节点原子判定并删除，禁用 lambda 避免 SerializedLambda 反序列化失败 */
    public static final class ExpiredSessionRemoveProcessor implements CacheEntryProcessor<String, SessionState, Boolean> {
        private final int defaultTimeoutSec;
        private final long now;

        public ExpiredSessionRemoveProcessor(int defaultTimeoutSec, long now) {
            this.defaultTimeoutSec = defaultTimeoutSec;
            this.now = now;
        }

        @Override
        public Boolean process(MutableEntry<String, SessionState> entry, Object... args) {
            SessionState s = entry.getValue();
            if (s == null || !isExpired(s, now, defaultTimeoutSec)) {
                return Boolean.FALSE;
            }
            entry.remove();
            return Boolean.TRUE;
        }
    }

    /** 静态顶层 EntryProcessor：无条件删除指定会话，禁用 lambda 避免 SerializedLambda 反序列化失败 */
    public static final class ForceSessionRemoveProcessor implements CacheEntryProcessor<String, SessionState, Boolean> {
        @Override
        public Boolean process(MutableEntry<String, SessionState> entry, Object... args) {
            if (entry.getValue() == null) {
                return Boolean.FALSE;
            }
            entry.remove();
            return Boolean.TRUE;
        }
    }
}
