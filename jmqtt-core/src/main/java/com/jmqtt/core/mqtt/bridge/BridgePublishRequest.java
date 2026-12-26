package com.jmqtt.core.mqtt.bridge;

import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;

/** Source 桥接器反向注入请求（普通 POJO） */
@Getter
@Setter
public class BridgePublishRequest {

    private String topic;
    private int qos;
    private boolean retain;
    private byte[] payload;
    /** 可选，为空时由 core 填充为 bridge:{bridgeId} */
    private String clientId;
    private String username;
    private Map<Integer, Object> mqtt5Properties = new HashMap<>();
    /** 来源桥接器 ID，写入消息 header 供 Sink 防环 */
    private String originBridgeId;
}
