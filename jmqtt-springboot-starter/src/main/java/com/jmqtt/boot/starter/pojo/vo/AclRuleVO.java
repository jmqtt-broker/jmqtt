package com.jmqtt.boot.starter.pojo.vo;

import com.jmqtt.core.cluster.AclRule;
import lombok.Data;

/** ACL 规则视图 */
@Data
public class AclRuleVO {

    private String id;
    private String principalType;
    private String principal;
    private String action;
    private String topicFilter;
    private String effect;
    private int priority;
    private boolean enabled;
    private String remark;
    private long createTime;
    private long updateTime;

    public static AclRuleVO of(AclRule rule) {
        AclRuleVO vo = new AclRuleVO();
        vo.setId(rule.getId());
        vo.setPrincipalType(rule.getPrincipalType());
        vo.setPrincipal(rule.getPrincipal());
        vo.setAction(rule.getAction());
        vo.setTopicFilter(rule.getTopicFilter());
        vo.setEffect(rule.getEffect());
        vo.setPriority(rule.getPriority());
        vo.setEnabled(rule.isEnabled());
        vo.setRemark(rule.getRemark());
        vo.setCreateTime(rule.getCreateTime());
        vo.setUpdateTime(rule.getUpdateTime());
        return vo;
    }
}
