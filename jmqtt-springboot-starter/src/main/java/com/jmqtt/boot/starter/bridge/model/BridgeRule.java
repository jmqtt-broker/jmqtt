package com.jmqtt.boot.starter.bridge.model;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;

/** 桥接规则（Ignite 持久化 POJO，禁止使用 Java record） */
@Getter
@Setter
public class BridgeRule implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String DIRECTION_SINK = "SINK";
    public static final String DIRECTION_SOURCE = "SOURCE";

    private String id;
    private String bridgeId;
    /** 规则方向：SINK（集群 → 目标服务）或 SOURCE（目标服务 → 集群） */
    private String direction = DIRECTION_SINK;
    private boolean enabled;
    /** SINK：MQTT topicFilter（支持 +/#）；SOURCE：外部消费的 topic/queue 名 */
    private String topicFilter;
    /** SINK：目标 Kafka topic / PostgreSQL 表名 */
    private String targetTopic;
    /** SINK（PostgreSQL）：可选自定义 INSERT SQL，占位符 ${topic}/${clientId}/${qos}/${retain}/${payload}/${timestamp} */
    private String sqlTemplate;
    /** SOURCE：目标 topic 表达式，例如 devices/${payload.deviceId}/telemetry */
    private String targetTopicExpr;
    /** SOURCE：表达式解析失败时的回退 topic */
    private String defaultTargetTopic;
    /** SOURCE：注入 Broker 的 QoS（0/1/2） */
    private int qos;
    /** SOURCE：注入 Broker 时是否作为 retain 消息 */
    private boolean retain;
    private long createdAt;
    private long updatedAt;
}
