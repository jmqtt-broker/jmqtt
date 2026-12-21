package com.jmqtt.boot.starter.pojo.vo;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;

/**
 * 离线消息 VO。
 * 缓存结构为 Map<归属客户端 clientId, List<Message>>，每条消息的 index 为其在归属客户端列表中的下标。
 * payload 统一以 Base64 传输，避免二进制载荷损坏。
 */
@Getter
@Setter
public class OfflineMessageVO {

    /** 归属客户端（订阅者）clientId */
    private String clientId;

    /** 发布者 clientId */
    private String publisherClientId;

    /** 该消息在归属客户端离线消息列表中的下标，用于单条删除 */
    private int index;

    private String topic;

    /** Base64 编码的载荷 */
    private String payload;

    /** 展示编码，离线消息统一按 plain 处理 */
    private String encoding = "plain";

    private int qos;

    private boolean retain;

    /** 消息存储时间，毫秒时间戳 */
    private long timestamp;

    /** 过期时间 = 存储时间 + messageExpiryInterval * 1000，无有效期时为 null */
    private Long expiryTime;

    private Boolean payloadFormatIndicator;

    private Integer messageExpiryInterval;

    private String contentType;

    private String responseTopic;

    private String correlationData;

    private List<UserPropertyVO> userProperties = new ArrayList<>();

    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    public static class UserPropertyVO {
        private String key;
        private String value;
    }
}
