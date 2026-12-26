package com.jmqtt.core.mqtt.store;

import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.model.SessionState;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheEntryProcessor;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;

import javax.cache.processor.MutableEntry;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Broker 启动期会话自愈。
 *
 * <p>sessionCache 位于持久化的 HOT 区，进程异常退出或优雅关闭未等离线落盘时，
 * 磁盘上会残留 state=ONLINE 的会话；本节点重启后 Netty 尚未监听，名下连接必然已不存在。
 * 本类在 JmqttCluster.start() 之后、NettyServer.start() 之前执行，按主键节点原子修复：
 * <ul>
 *   <li>本节点残留 ONLINE（onlineTime 早于本次启动时刻）：cleanStart=true 直接删除会话及子资源；
 *       cleanStart=false 转为 OFFLINE 并重算 expireTime，保留持久订阅与离线消息。</li>
 *   <li>brokerId 不在集群存活节点集合中的孤儿会话：直接删除。</li>
 *   <li>已过期 OFFLINE 会话：复用过期口径删除。</li>
 *   <li>其他存活节点名下的 ONLINE 会话：真实连接，不动。</li>
 * </ul>
 *
 * <p>所有缓存操作必须 try-catch 降级；EntryProcessor 使用静态顶层类，禁用 lambda 避免 SerializedLambda 反序列化失败。
 */
@Slf4j
public final class SessionStartupRecovery {

    private SessionStartupRecovery() {
    }

    /**
     * @param startupTime 本次 broker 进程启动时刻（毫秒），用于区分磁盘残留 ONLINE 与启动后新建立的连接
     */
    public static void recover(long startupTime) {
        IgniteCache<String, SessionState> cache = JmqttCluster.getSessionCache();
        if (cache == null) {
            return;
        }
        Set<String> alive = JmqttCluster.aliveBrokerIds();
        String self = JmqttCluster.getLocalBrokerId();
        long now = System.currentTimeMillis();
        int defaultTimeoutSec = ExpiredSessionCleanupService.defaultSessionTimeout();

        List<String> candidates = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, SessionState>> cur =
                     cache.query(new ScanQuery<String, SessionState>())) {
            for (javax.cache.Cache.Entry<String, SessionState> e : cur) {
                SessionState s = e.getValue();
                if (s == null) {
                    continue;
                }
                String brokerId = s.getBrokerId();
                boolean orphan = brokerId != null && !alive.contains(brokerId);
                boolean staleSelfOnline = s.getState() == SessionState.StateEnum.ONLINE
                        && (self == null || self.equals(brokerId))
                        && (s.getOnlineTime() == null || s.getOnlineTime() < startupTime);
                boolean expired = ExpiredSessionCleanupService.isExpired(s, now, defaultTimeoutSec);
                if (orphan || staleSelfOnline || expired) {
                    candidates.add(e.getKey());
                }
            }
        } catch (Exception e) {
            log.warn("[SessionStartupRecovery] scan sessionCache failed", e);
            return;
        }

        int dropped = 0;
        int offlined = 0;
        Set<String> aliveSnapshot = new HashSet<>(alive);
        for (String clientId : candidates) {
            try {
                Integer result = cache.invoke(clientId, new StartupSessionFixProcessor(
                        self, aliveSnapshot, startupTime, now, defaultTimeoutSec));
                if (result == null) {
                    continue;
                }
                if (result == 1) {
                    ExpiredSessionCleanupService.cleanupResidualState(clientId);
                    dropped++;
                } else if (result == 2) {
                    // 持久会话保留订阅/离线消息/遗嘱，仅清本节点内存态与定时任务
                    ExpiredSessionCleanupService.cleanupLocalRuntimeState(clientId);
                    offlined++;
                }
            } catch (Exception e) {
                log.warn("[SessionStartupRecovery] repair session failed, clientId={}", clientId, e);
            }
        }
        if (!candidates.isEmpty()) {
            log.info("[SessionStartupRecovery] completed: scanned={}, dropped={}, offlined={}",
                    candidates.size(), dropped, offlined);
        }
    }

    /** 返回 0=不处理，1=删除会话，2=转为 OFFLINE */
    public static final class StartupSessionFixProcessor implements CacheEntryProcessor<String, SessionState, Integer> {
        private final String selfBrokerId;
        private final Set<String> aliveBrokerIds;
        private final long startupTime;
        private final long now;
        private final int defaultTimeoutSec;

        public StartupSessionFixProcessor(String selfBrokerId, Set<String> aliveBrokerIds,
                                          long startupTime, long now, int defaultTimeoutSec) {
            this.selfBrokerId = selfBrokerId;
            this.aliveBrokerIds = aliveBrokerIds;
            this.startupTime = startupTime;
            this.now = now;
            this.defaultTimeoutSec = defaultTimeoutSec;
        }

        @Override
        public Integer process(MutableEntry<String, SessionState> entry, Object... args) {
            SessionState s = entry.getValue();
            if (s == null) {
                return 0;
            }
            String brokerId = s.getBrokerId();
            boolean orphan = brokerId != null && !aliveBrokerIds.contains(brokerId);
            boolean selfOnline = s.getState() == SessionState.StateEnum.ONLINE
                    && (selfBrokerId == null || selfBrokerId.equals(brokerId))
                    && (s.getOnlineTime() == null || s.getOnlineTime() < startupTime);
            boolean expired = ExpiredSessionCleanupService.isExpired(s, now, defaultTimeoutSec);
            if (!orphan && !selfOnline && !expired) {
                return 0;
            }
            if (orphan || expired || Boolean.TRUE.equals(s.getCleanStart())) {
                entry.remove();
                return 1;
            }
            // 本节点残留的 cleanStart=false ONLINE 会话：转 OFFLINE 并重算会话过期窗口
            int timeoutSec = defaultTimeoutSec;
            Map<Integer, Object> props = s.getPropertyMap();
            if (props != null && props.get(MqttProperties.SESSION_EXPIRY_INTERVAL) instanceof Number n) {
                timeoutSec = n.intValue();
            }
            s.setState(SessionState.StateEnum.OFFLINE);
            s.setOfflineTime(now);
            s.setExpireTime(now + Math.max(timeoutSec, 0) * 1000L);
            entry.setValue(s);
            return 2;
        }
    }
}
