package com.jmqtt.boot.starter.pojo.vo;

import lombok.Data;

/** ACL 规则新建/编辑表单 */
@Data
public class AclRuleForm {

    private String principalType;
    private String principal;
    private String action;
    private String topicFilter;
    private String effect;
    private int priority;
    private Boolean enabled = true;
    private String remark;
}
