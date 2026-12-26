package com.jmqtt.core.mqtt.bridge;

import lombok.Getter;

/** 订阅事件（扩展点，starter 可按需监听） */
@Getter
public final class SubscribeEvent {

    private final String clientId;
    private final String username;
    private final String topicFilter;
    private final int qos;
    private final long timestamp;

    public SubscribeEvent(String clientId, String username, String topicFilter, int qos, long timestamp) {
        this.clientId = clientId;
        this.username = username;
        this.topicFilter = topicFilter;
        this.qos = qos;
        this.timestamp = timestamp;
    }
}
