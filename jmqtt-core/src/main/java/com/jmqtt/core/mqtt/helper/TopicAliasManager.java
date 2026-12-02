package com.jmqtt.core.mqtt.helper;

import cn.hutool.core.map.MapUtil;
import com.baomidou.mybatisplus.core.toolkit.StringUtils;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class TopicAliasManager {

    private final static Map<String, Map<Integer, String>> TOPIC_ALIAS_MAP = new ConcurrentHashMap<>();

    private final static Map<String, Map<String, Integer>> DOWN_ALIAS_MAP = new ConcurrentHashMap<>();

    private final static Map<String, AtomicInteger> DOWN_ALIAS_COUNTER = new ConcurrentHashMap<>();

    public static void put(String clientId, Integer alias, String topic) {
        Map<Integer, String> aliasMap = TOPIC_ALIAS_MAP.computeIfAbsent(clientId, k -> MapUtil.newConcurrentHashMap());
        aliasMap.put(alias, topic);
    }

    public static String get(String clientId, Integer alias) {
        Map<Integer, String> aliasMap = TOPIC_ALIAS_MAP.get(clientId);
        if (aliasMap != null) {
            return aliasMap.get(alias);
        }
        return null;
    }

    public static String getRealTopic(Message message) {
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        if (StringUtils.isBlank(topic)) {
            Map<Integer, Object> properties = message.getProperties();
            if (properties != null && !properties.isEmpty()) {
                Integer topicAlias = (Integer) properties.get(MqttProperties.MqttPropertyType.TOPIC_ALIAS.value());
                topic = get(message.getClientId(), topicAlias);
            }
        }
        return topic;
    }

    public static void remove(String clientId, Integer alias) {
        Map<Integer, String> aliasMap = TOPIC_ALIAS_MAP.get(clientId);
        if (aliasMap != null) {
            aliasMap.remove(alias);
        }
    }

    public static void clear(String clientId) {
        TOPIC_ALIAS_MAP.remove(clientId);
        DOWN_ALIAS_MAP.remove(clientId);
        DOWN_ALIAS_COUNTER.remove(clientId);
    }

    public static int[] getOrAssignDownAlias(String subClientId, String topic, Integer aliasMax) {
        if (aliasMax == null || aliasMax <= 0) {
            return null;
        }
        Map<String, Integer> topicToAlias = DOWN_ALIAS_MAP.computeIfAbsent(subClientId, k -> MapUtil.newConcurrentHashMap());
        Integer existing = topicToAlias.get(topic);
        if (existing != null) {
            return new int[]{existing, 1};
        }
        AtomicInteger counter = DOWN_ALIAS_COUNTER.computeIfAbsent(subClientId, k -> new AtomicInteger(0));
        int next;
        int attempts = 0;
        do {
            next = counter.incrementAndGet();
            if (next > aliasMax) {
                counter.set(0);
                next = 1;
            }
            attempts++;
            if (attempts > aliasMax) {
                log.warn("[TopicAlias] down alias pool exhausted for client={}, aliasMax={}", subClientId, aliasMax);
                return null;
            }
        } while (topicToAlias.containsValue(next));
        topicToAlias.put(topic, next);
        return new int[]{next, 0};
    }

}
