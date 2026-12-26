package com.jmqtt.boot.starter.pojo.vo;

import com.jmqtt.core.mqtt.metrics.MetricsInspectionService;
import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;

/**
 * 订阅关系 VO（对应 subscriptionCache 中的 Subscription）。
 * 与前端 SubscriptionVO 类型对齐；注意 Subscription 模型本身不含订阅时间。
 */
@Getter
@Setter
public class SubscriptionVO {

    /** 唯一键 clientId:topic */
    private String id;

    private String clientId;

    private String topic;

    private int qos;

    /** 该订阅所在（持有连接的）集群节点 */
    private String brokerId;

    /** MQTT 5.0 订阅选项 */
    private Boolean noLocal;
    private Boolean retainAsPublished;
    private Integer retainHandling;
    private Integer subscriptionIdentifier;

    /** MQTT 5.0 用户属性 */
    private Map<String, String> userProperties = new HashMap<>();

    /** 该订阅的累计消息与流量统计（按 clientId:topic 关联，无统计时为 null） */
    private MetricsInspectionService.DirectionVO metrics;
}
