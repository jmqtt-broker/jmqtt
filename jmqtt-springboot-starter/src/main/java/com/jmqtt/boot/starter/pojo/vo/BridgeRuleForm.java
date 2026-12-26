package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

/** 桥接规则创建/编辑表单 */
@Getter
@Setter
public class BridgeRuleForm {

    private String direction;
    private Boolean enabled;
    private String topicFilter;
    private String targetTopic;
    private String sqlTemplate;
    private String targetTopicExpr;
    private String defaultTargetTopic;
    private Integer qos;
    private Boolean retain;
}
