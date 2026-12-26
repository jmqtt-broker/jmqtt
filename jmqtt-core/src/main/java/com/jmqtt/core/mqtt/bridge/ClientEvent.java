package com.jmqtt.core.mqtt.bridge;

import lombok.Getter;

/** 客户端上下线事件（扩展点，starter 可按需监听） */
@Getter
public final class ClientEvent {

    public enum Type {
        CONNECT, DISCONNECT
    }

    private final Type type;
    private final String clientId;
    private final String username;
    private final String brokerId;
    private final long timestamp;

    public ClientEvent(Type type, String clientId, String username, String brokerId, long timestamp) {
        this.type = type;
        this.clientId = clientId;
        this.username = username;
        this.brokerId = brokerId;
        this.timestamp = timestamp;
    }
}
