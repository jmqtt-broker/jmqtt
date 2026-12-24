package com.jmqtt.core.mqtt.helper;

import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.model.SubTopic;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.netty.session.ClientSession;
import lombok.extern.slf4j.Slf4j;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * SUBSCRIBE 限额校验：单客户端最大订阅数、最大订阅层级。
 * 逐条返回 SUBACK 原因码（0 表示放行），不中断连接也不影响同报文中其它订阅。
 */
@Slf4j
public final class SubscriptionLimitValidator {

    private static final byte MQTT_3_REJECT = (byte) 0x80;

    private SubscriptionLimitValidator() {
    }

    /**
     * @return 与 subTopics 等长的原因码数组，0 表示放行
     */
    public static byte[] validate(ClientSession clientSession, List<SubTopic> subTopics,
                                  BrokerConfig brokerConfig, SessionStore sessionStore) {
        String clientId = clientSession.getClientId();
        byte[] rejections = new byte[subTopics.size()];
        Integer maxLevel = brokerConfig.getMaxSubscriptionLevel();
        Integer maxCount = brokerConfig.getMaxSubscriptionsPerClient();
        boolean checkLevel = maxLevel != null && maxLevel > 0;
        boolean checkCount = maxCount != null && maxCount > 0;

        // 重复订阅同一主题（改 QoS）不额外占用配额；按现有订阅集合初始化计数
        Set<String> countedTopics = new HashSet<>();
        if (checkCount) {
            try {
                Set<Subscription> existing = sessionStore.getSubscriptions(clientId);
                if (existing != null) {
                    for (Subscription sub : existing) {
                        if (sub != null && sub.getTopic() != null) {
                            countedTopics.add(sub.getTopic());
                        }
                    }
                }
            } catch (Exception e) {
                log.warn("read existing subscriptions for limit check failed, clientId={}", clientId, e);
            }
        }

        for (int i = 0; i < subTopics.size(); i++) {
            String topic = subTopics.get(i).getTopicName();
            if (checkLevel) {
                int level = TopicFilterUtil.topicLevelCount(topic);
                if (level > maxLevel) {
                    rejections[i] = clientSession.isMqtt5()
                            ? Reason.TOPIC_FILTER_INVALID.getReasonCode() : MQTT_3_REJECT;
                    log.warn("SUBSCRIBE rejected by max subscription level, clientId={}, topic={}, level={}, max={}",
                            clientId, topic, level, maxLevel);
                    continue;
                }
            }
            if (checkCount && !countedTopics.contains(topic)) {
                if (countedTopics.size() >= maxCount) {
                    rejections[i] = clientSession.isMqtt5()
                            ? Reason.QUOTA_EXCEEDED.getReasonCode() : MQTT_3_REJECT;
                    log.warn("SUBSCRIBE rejected by max subscriptions per client, clientId={}, topic={}, count={}, max={}",
                            clientId, topic, countedTopics.size(), maxCount);
                    continue;
                }
                countedTopics.add(topic);
            }
        }
        return rejections;
    }
}
