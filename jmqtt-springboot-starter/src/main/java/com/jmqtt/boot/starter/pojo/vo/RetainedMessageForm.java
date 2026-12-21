package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

import java.util.List;

/** 控制台发布保留消息的表单：payload 为 Base64 字符串 */
@Getter
@Setter
public class RetainedMessageForm {

    private String topic;

    /** Base64 编码后的消息载荷 */
    private String payload;

    /** 编码格式：plain / base64 / hex，仅用于展示还原 */
    private String encoding;

    private Integer qos;

    private Boolean payloadFormatIndicator;

    private Integer messageExpiryInterval;

    private String contentType;

    private String responseTopic;

    private String correlationData;

    private List<UserPropertyForm> userProperties;

    @Getter
    @Setter
    public static class UserPropertyForm {
        private String key;
        private String value;
    }
}
