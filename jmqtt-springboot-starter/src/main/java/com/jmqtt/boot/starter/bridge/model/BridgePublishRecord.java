package com.jmqtt.boot.starter.bridge.model;

import com.jmqtt.core.mqtt.bridge.PublishEvent;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 跨节点转发的桥接发布事件（Ignite messaging 载荷）。
 *
 * <p>使用普通可变 POJO + HashMap，避免直接序列化 {@link PublishEvent} 中的
 * {@code Collections.unmodifiableMap} 导致 BinaryMarshaller 反序列化失败；
 * {@code hops} 限制转发跳数，防止 owner 切换期间消息在多节点间来回弹跳。
 */
@Getter
@Setter
public final class BridgePublishRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    private String bridgeId;
    private String topic;
    private int qos;
    private boolean retain;
    private byte[] payload;
    private String clientId;
    private String username;
    private long storeTime;
    private int messageId;
    private Map<Integer, Object> mqtt5Properties = new HashMap<>();
    private String originBridgeId;
    private int hops;

    public BridgePublishRecord() {
    }

    public BridgePublishRecord(String bridgeId, PublishEvent event, int hops) {
        this.bridgeId = bridgeId;
        this.topic = event.getTopic();
        this.qos = event.getQos();
        this.retain = event.isRetain();
        this.payload = event.copyPayload();
        this.clientId = event.getClientId();
        this.username = event.getUsername();
        this.storeTime = event.getStoreTime();
        this.messageId = event.getMessageId();
        this.mqtt5Properties = event.getMqtt5Properties() == null
                ? new HashMap<>() : new HashMap<>(event.getMqtt5Properties());
        this.originBridgeId = event.getOriginBridgeId();
        this.hops = hops;
    }

    public PublishEvent toPublishEvent() {
        return new PublishEvent(topic, qos, retain, payload, clientId, username,
                storeTime, messageId, mqtt5Properties, originBridgeId);
    }
}
