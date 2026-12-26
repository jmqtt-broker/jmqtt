package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

/** 桥接规则 VO */
@Getter
@Setter
public class BridgeRuleVO {

    private String id;
    private String bridgeId;
    private String direction;
    private boolean enabled;
    private String topicFilter;
    private String targetTopic;
    private String sqlTemplate;
    private String targetTopicExpr;
    private String defaultTargetTopic;
    private int qos;
    private boolean retain;
    private long createdAt;
    private long updatedAt;
}
