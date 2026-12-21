package com.jmqtt.boot.starter.pojo.vo;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;

/** 保留消息 VO：payload 统一以 Base64 传输，encoding 记录发布时选择的编码格式 */
@Getter
@Setter
public class RetainedMessageVO {

    /** 保留消息的唯一键，即 topic */
    private String topic;

    /** 消息载荷，Base64 编码 */
    private String payload;

    /** 发布时选择的编码：plain / base64 / hex */
    private String encoding;

    private int qos;

    private boolean retain = true;

    /** 存储时间，毫秒时间戳 */
    private long timestamp;

    /** 发布者 clientId（控制台发布时为 console-<用户名>） */
    private String clientId;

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
