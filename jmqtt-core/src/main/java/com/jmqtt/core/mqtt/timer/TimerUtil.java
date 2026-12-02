package com.jmqtt.core.mqtt.timer;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.jmqtt.core.common.JmqttConst;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.store.MessageStore;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class TimerUtil {

    private static final AtomicInteger DELAY_PUB_COUNT = new AtomicInteger(0);

    private static ScheduleTaskScheduler scheduler;

    public static synchronized void start() {
        if (scheduler == null) {
            scheduler = new ScheduleTaskScheduler();
        }
        scheduler.start();
        scheduler.registerHandler(TimerType.SESSION, task -> {
            String clientId = task.getData();
            log.info("session timeout, clientId: {}", clientId);
            JmqttContext.getSessionStore().clearSession(clientId, true);
        });
        scheduler.registerHandler(TimerType.WILL, task -> {
            try {
                log.info("will publish, clientId: {}", task.getTimerId());
                Message willMessage = JSONUtil.toBean(task.getData(), Message.class);
                JmqttContext.getMessageDispatcher().accept(willMessage);
                MessageStore messageStore = JmqttContext.getMessageStore();
                Boolean retain = (Boolean) willMessage.getHeader(MessageHeader.RETAIN);
                if (retain != null && retain) {
                    messageStore.retainHandle(willMessage);
                }
                messageStore.clearWillMessageLocalOnlyAsync(willMessage.getClientId());
            } catch (Exception e) {
                log.warn("will timeout and publish failure: {}", task.getData());
            }
        });
        scheduler.registerHandler(TimerType.DELAY_PUB, task -> {
            try {
                DELAY_PUB_COUNT.decrementAndGet();
                log.debug("delay publish: {}", task.getTimerId());
                Message message = JSONUtil.toBean(task.getData(), Message.class);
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
        if (StrUtil.isBlank(topic)) {
            return false;
        }
        String prefix = JmqttConst.DELAY_IDENTIFIERS + "/";
        return topic.startsWith(prefix) && topic.indexOf('/', prefix.length()) > 0;
    }

    public static String extractRealTopic(String topic) {
        if (!isDelayTopic(topic)) {
            return null;
        }
        String prefix = JmqttConst.DELAY_IDENTIFIERS + "/";
        int secondSlash = topic.indexOf('/', prefix.length());
        if (secondSlash < 0 || secondSlash == topic.length() - 1) {
            return null;
        }
        return topic.substring(secondSlash + 1);
    }

    public static int extractDelaySeconds(String topic) {
        if (!isDelayTopic(topic)) {
            return -1;
        }
        String prefix = JmqttConst.DELAY_IDENTIFIERS + "/";
        int secondSlash = topic.indexOf('/', prefix.length());
        if (secondSlash < 0 || secondSlash == prefix.length()) {
            return -1;
        }
        String delayStr = topic.substring(prefix.length(), secondSlash);
        try {
            int sec = Integer.parseInt(delayStr);
            return sec > 0 ? sec : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    public static boolean createDelayPubTask(Message message) {
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        if (!isDelayTopic(topic)) {
            return false;
        }
        int delaySec = extractDelaySeconds(topic);
        String realTopic = extractRealTopic(topic);
        if (delaySec < 0 || StrUtil.isBlank(realTopic)) {
            log.warn("delay publish parse failed, drop message, topic={}, clientId={}", topic, message.getClientId());
            return true;
        }
        int maxConcurrency = JmqttContext.getJmqttConfig().getBroker().getMaxDelayPubConcurrency();
        if (DELAY_PUB_COUNT.get() >= maxConcurrency) {
            log.warn("delay pub concurrency {} >= max {}, drop message, clientId={}",
                    DELAY_PUB_COUNT.get(), maxConcurrency, message.getClientId());
            return true;
        }
        if (DELAY_PUB_COUNT.incrementAndGet() > maxConcurrency) {
            DELAY_PUB_COUNT.decrementAndGet();
            log.warn("delay pub concurrency {} >= max {}, drop message, clientId={}",
                    DELAY_PUB_COUNT.get(), maxConcurrency, message.getClientId());
            return true;
        }
        message.putHeader(MessageHeader.TOPIC, realTopic);
        String timerId = "delay_pub_" + message.getClientId() + "_" + message.getMsgId() + "_" + System.nanoTime();
        String data = JSONUtil.toJsonStr(message);
        try {
            add(timerId, TimerType.DELAY_PUB, delaySec, data);
            return true;
        } catch (Exception e) {
            DELAY_PUB_COUNT.decrementAndGet();
            log.warn("create delay pub task failed, drop message, topic={}, clientId={}", topic, message.getClientId(), e);
            return true;
        }
    }
}
