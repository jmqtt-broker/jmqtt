package com.jmqtt.core.mqtt.timer;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.jmqtt.core.cluster.ClusterAclStore;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.common.JmqttConst;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.bridge.BrokerEventRegistry;
import com.jmqtt.core.mqtt.bridge.PublishEvent;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.store.MessageStore;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteAtomicLong;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class TimerUtil {

    /** 单机降级计数（集群未启动时使用） */
    private static final AtomicInteger LOCAL_DELAY_PUB_COUNT = new AtomicInteger(0);

    /**
     * 已释放配额的 timerId → 释放时间戳。保证 handler 执行、cancel、二次确认失败三条路径
     * 对同一 timerId 只 decrement 一次。定期清理超过 TTL 的条目防止无限累积。
     */
    private static final ConcurrentHashMap<String, Long> QUOTA_RELEASED = new ConcurrentHashMap<>();
    private static final long QUOTA_TTL_MS = 3_600_000L; // 1 小时
    private static volatile long quotaLastSweep = 0L;
    /** 配额幂等表软上限：超过只告警不清空（清空会破坏幂等导致配额重复释放） */
    private static final int QUOTA_WARN_THRESHOLD = 100_000;
    private static final AtomicBoolean quotaOverflowWarned = new AtomicBoolean(false);

    private static ScheduleTaskScheduler scheduler;

    public static synchronized void start() {
        if (scheduler == null) {
            scheduler = new ScheduleTaskScheduler();
        }
        // 关键：先注册 handler 再 start()。
        // start() 内部 reload() 会对过期任务补执行（dispatchTask），若 handler 未注册会丢失任务。
        scheduler.registerHandler(TimerType.SESSION, task -> {
            String clientId = task.getData();
            log.debug("session timeout, clientId: {}", clientId);
            JmqttContext.getSessionStore().clearSession(clientId, true);
        });
        scheduler.registerHandler(TimerType.WILL, task -> {
            try {
                log.debug("will publish, clientId: {}", task.getTimerId());
                Message willMessage = JSONUtil.toBean(task.getData(), Message.class);
                JmqttContext.getMessageDispatcher().accept(willMessage);
                MessageStore messageStore = JmqttContext.getMessageStore();
                Boolean retain = (Boolean) willMessage.getHeader(MessageHeader.RETAIN);
                if (retain != null && retain) {
                    messageStore.retainHandle(willMessage);
                }
                messageStore.clearWillMessage(willMessage.getClientId());
            } catch (Exception e) {
                log.warn("will timeout and publish failure: {}", task.getData());
            }
        });
        scheduler.registerHandler(TimerType.DELAY_PUB, task -> {
            try {
                releaseDelayPubQuotaOnce(task.getTimerId());
                log.debug("delay publish: {}", task.getTimerId());
                Message message = JSONUtil.toBean(task.getData(), Message.class);
                String topic = (String) message.getHeader(MessageHeader.TOPIC);
                String username = ClusterAclStore.resolveUsername(message.getClientId());
                if (!ClusterAclStore.isAllowedPublish(message.getClientId(), username, topic)) {
                    log.warn("delay publish denied by ACL, clientId={}, username={}, topic={}",
                            message.getClientId(), username, topic);
                    return;
                }
                // 延迟消息到期后同样触发 Sink 桥接监听（ACL 已在上方通过）
                BrokerEventRegistry registry = JmqttContext.getEventRegistry();
                if (registry != null) {
                    Object qosValue = message.getHeader(MessageHeader.QOS);
                    int qos = qosValue instanceof Number n ? n.intValue() : 0;
                    Boolean retain = (Boolean) message.getHeader(MessageHeader.RETAIN);
                    registry.firePublish(new PublishEvent(topic, qos, retain != null && retain,
                            message.getPayload(), message.getClientId(), username, message.getStoreTime(),
                            message.getMsgId(), message.getProperties(),
                            (String) message.getHeader(MessageHeader.BRIDGE_ORIGIN)));
                }
                JmqttContext.getMessageDispatcher().accept(message);
                MessageStore messageStore = JmqttContext.getMessageStore();
                Boolean retain = (Boolean) message.getHeader(MessageHeader.RETAIN);
                if (retain != null && retain) {
                    messageStore.retainHandle(message);
                }
            } catch (Exception e) {
                log.warn("delay message timeout and publish failure: {}", task.getData());
            }
        });
        scheduler.start();
    }

    public static synchronized void stop() {
        if (scheduler != null) {
            scheduler.stop();
            scheduler.unregisterHandler(TimerType.SESSION);
            scheduler.unregisterHandler(TimerType.WILL);
            scheduler.unregisterHandler(TimerType.DELAY_PUB);
        }
    }

    public static synchronized ScheduleTaskScheduler getScheduler() {
        if (scheduler == null) {
            scheduler = new ScheduleTaskScheduler();
        }
        return scheduler;
    }

    public static void registerHandler(TimerType type, TaskHandler handler) {
        getScheduler().registerHandler(type, handler);
    }

    public static void unregisterHandler(TimerType type) {
        getScheduler().unregisterHandler(type);
    }

    public static void add(String timerId, TimerType type, long delaySec, String data) {
        if (StrUtil.isBlank(timerId) || type == null || delaySec <= 0) {
            throw new IllegalArgumentException("timerId, type must not be blank, delaySec must > 0");
        }
        getScheduler().create(timerId, type, delaySec, data);
    }

    public static void addCycle(String timerId, TimerType type, long cycleSec, String data) {
        if (StrUtil.isBlank(timerId) || type == null || cycleSec <= 0) {
            throw new IllegalArgumentException("timerId, type must not be blank, cycleSec must > 0");
        }
        getScheduler().create(timerId, type, cycleSec, data, true, (int) cycleSec);
    }

    public static void cancel(String timerId) {
        getScheduler().cancel(timerId);
    }

    public static boolean exists(String timerId) {
        return getScheduler().exists(timerId);
    }

    public static void reschedule(String timerId, long newDelaySec) {
        getScheduler().reschedule(timerId, newDelaySec);
    }

    public static int activeCount() {
        return scheduler != null ? scheduler.activeTaskCount() : 0;
    }

    public static boolean isDelayTopic(String topic) {
        if (topic == null) return false;
        if (topic.charAt(0) != '$') return false;
        int len = topic.length();
        if (len < JmqttConst.DELAY_PREFIX.length()) return false;
        return topic.startsWith(JmqttConst.DELAY_PREFIX) && topic.indexOf('/', JmqttConst.DELAY_PREFIX.length()) > 0;
    }

    public static String extractRealTopic(String topic) {
        int secondSlash = topic.indexOf('/', JmqttConst.DELAY_PREFIX.length());
        if (secondSlash < 0 || secondSlash == topic.length() - 1) {
            return null;
        }
        return topic.substring(secondSlash + 1);
    }

    public static int extractDelaySeconds(String topic) {
        int secondSlash = topic.indexOf('/', JmqttConst.DELAY_PREFIX.length());
        if (secondSlash < 0 || secondSlash == JmqttConst.DELAY_PREFIX.length()) {
            return -1;
        }
        String delayStr = topic.substring(JmqttConst.DELAY_PREFIX.length(), secondSlash);
        try {
            int sec = Integer.parseInt(delayStr);
            return sec > 0 ? sec : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /** 读取当前延迟消息并发数：优先集群计数，未启动集群时降级到本地计数 */
    private static long getDelayPubCount() {
        IgniteAtomicLong counter = JmqttCluster.getDelayPubCounter();
        return counter != null ? counter.get() : LOCAL_DELAY_PUB_COUNT.get();
    }

    /** 占用一个延迟消息配额 */
    private static long acquireDelayPubQuota() {
        IgniteAtomicLong counter = JmqttCluster.getDelayPubCounter();
        return counter != null ? counter.incrementAndGet() : LOCAL_DELAY_PUB_COUNT.incrementAndGet();
    }

    /** 真正 decrement 一次配额（仅供幂等入口调用） */
    private static void doReleaseDelayPubQuota() {
        IgniteAtomicLong counter = JmqttCluster.getDelayPubCounter();
        if (counter != null) {
            counter.decrementAndGet();
        } else {
            LOCAL_DELAY_PUB_COUNT.decrementAndGet();
        }
    }

    /**
     * 幂等释放指定 DELAY_PUB 任务的配额。handler 执行、cancel、二次确认失败、create 失败
     * 四条路径都调它，保证一个 timerId 只 decrement 一次。
     * 用 QUOTA_RELEASED 记录已释放的 timerId，并按 TTL 惰性清理防止无限累积。
     */
    public static void releaseDelayPubQuotaOnce(String timerId) {
        if (timerId == null) {
            return;
        }
        long now = System.currentTimeMillis();
        // 惰性清理：每秒最多扫一次，移除超过 TTL 的条目
        if (now - quotaLastSweep > 1000L) {
            QUOTA_RELEASED.entrySet().removeIf(e -> now - e.getValue() > QUOTA_TTL_MS);
            quotaLastSweep = now;
            if (QUOTA_RELEASED.size() > QUOTA_WARN_THRESHOLD) {
                if (quotaOverflowWarned.compareAndSet(false, true)) {
                    log.warn("QUOTA_RELEASED exceeded threshold: size={}, threshold={}, check quota leak",
                            QUOTA_RELEASED.size(), QUOTA_WARN_THRESHOLD);
                }
            } else {
                quotaOverflowWarned.set(false);
            }
        }
        if (QUOTA_RELEASED.putIfAbsent(timerId, now) != null) {
            return; // 已释放过
        }
        doReleaseDelayPubQuota();
    }

    public static boolean createDelayPubTask(Message message) {
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        int delaySec = extractDelaySeconds(topic);
        String realTopic = extractRealTopic(topic);
        if (delaySec < 0 || StrUtil.isBlank(realTopic)) {
            log.warn("delay publish parse failed, drop message, topic={}, clientId={}", topic, message.getClientId());
            return true;
        }
        int maxConcurrency = JmqttContext.getJmqttConfig().getBroker().getMaxDelayPubConcurrency();
        if (getDelayPubCount() >= maxConcurrency) {
            log.warn("delay pub concurrency {} >= max {}, drop message, clientId={}",
                    getDelayPubCount(), maxConcurrency, message.getClientId());
            return true;
        }
        if (acquireDelayPubQuota() > maxConcurrency) {
            // 刚 acquire 就超限，timerId 尚未生成，直接回退这次 acquire
            doReleaseDelayPubQuota();
            log.warn("delay pub concurrency {} >= max {}, drop message, clientId={}",
                    getDelayPubCount(), maxConcurrency, message.getClientId());
            return true;
        }
        message.putHeader(MessageHeader.TOPIC, realTopic);
        String timerId = "delay_pub_" + message.getClientId() + "_" + message.getMsgId() + "_" + System.nanoTime();
        String data = JSONUtil.toJsonStr(message);
        try {
            add(timerId, TimerType.DELAY_PUB, delaySec, data);
            return true;
        } catch (Exception e) {
            releaseDelayPubQuotaOnce(timerId);
            log.warn("create delay pub task failed, drop message, topic={}, clientId={}", topic, message.getClientId(), e);
            return true;
        }
    }
}
