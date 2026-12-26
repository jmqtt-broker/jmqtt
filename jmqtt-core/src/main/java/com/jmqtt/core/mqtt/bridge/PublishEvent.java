package com.jmqtt.core.mqtt.bridge;

import lombok.Getter;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * 发布事件（core → starter 桥接监听）。
 *
 * <p>使用普通 POJO，payload 在构造时拷贝，避免异步桥接消费时被 Netty ByteBuf 释放或原消息改写。
 * {@code originBridgeId} 非空表示消息由 Source 桥接器注入，Sink 应跳过以防 A↔B 循环。
 */
@Getter
public final class PublishEvent {

    private final String topic;
    private final int qos;
    private final boolean retain;
    private final byte[] payload;
    private final String clientId;
    private final String username;
    private final long storeTime;
    private final int messageId;
    private final Map<Integer, Object> mqtt5Properties;
    private final String originBridgeId;

    public PublishEvent(String topic, int qos, boolean retain, byte[] payload, String clientId,
                        String username, long storeTime, int messageId,
                        Map<Integer, Object> mqtt5Properties, String originBridgeId) {
        this.topic = topic;
        this.qos = qos;
        this.retain = retain;
        this.payload = payload == null ? new byte[0] : payload.clone();
        this.clientId = clientId;
        this.username = username;
        this.storeTime = storeTime;
        this.messageId = messageId;
        this.mqtt5Properties = mqtt5Properties == null
                ? Collections.emptyMap() : Collections.unmodifiableMap(new HashMap<>(mqtt5Properties));
        this.originBridgeId = originBridgeId;
    }

    public byte[] copyPayload() {
        return payload.clone();
    }
}
