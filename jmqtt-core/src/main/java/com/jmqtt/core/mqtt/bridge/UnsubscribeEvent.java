package com.jmqtt.core.mqtt.bridge;

import lombok.Getter;

/** 取消订阅事件（扩展点，starter 可按需监听） */
@Getter
public final class UnsubscribeEvent {

    private final String clientId;
    private final String username;
    private final String topicFilter;
    private final long timestamp;

    public UnsubscribeEvent(String clientId, String username, String topicFilter, long timestamp) {
        this.clientId = clientId;
        this.username = username;
        this.topicFilter = topicFilter;
        this.timestamp = timestamp;
    }
}
