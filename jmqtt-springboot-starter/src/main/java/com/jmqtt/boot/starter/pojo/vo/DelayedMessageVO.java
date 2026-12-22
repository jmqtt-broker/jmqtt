package com.jmqtt.boot.starter.pojo.vo;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;

/**
 * 延时消息 VO（对应 scheduleTaskCache 中 type=DELAY_PUB 的任务）。
 * payload 统一以 Base64 传输，时间为毫秒时间戳，与前端 DelayedMessage 类型对齐。
 */
@Getter
@Setter
public class DelayedMessageVO {

    /** 定时任务唯一键，删除时使用 */
    private String timerId;

    /** 发布者 clientId */
    private String clientId;

    /** 真实投递 Topic（已剥离 $delay/秒数/ 前缀） */
    private String topic;

    /** Base64 编码的载荷 */
    private String payload;

    /** 展示编码，延时消息统一按 plain 处理 */
    private String encoding = "plain";

    private int qos;

    private boolean retain;

    /** 发布时间，毫秒时间戳 */
    private long publishTime;

    /** 延时秒数 */
    private long delaySeconds;

    /** 计划发送时间，毫秒时间戳 */
    private long scheduledTime;

    /** 负责执行该任务集群节点 */
    private String ownerBrokerId;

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
