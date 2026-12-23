package com.jmqtt.core.cluster;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * ACL 规则：按主体类型（USERNAME / CLIENT_ID）+ 动作（CONNECT / PUBLISH / SUBSCRIBE）授权。
 * 注意：Ignite BinaryMarshaller 使用反射写字段，禁止改为 Java record。
 */
@Getter
@Setter
@NoArgsConstructor
public class AclRule {

    public static final String PRINCIPAL_USERNAME = "USERNAME";
    public static final String PRINCIPAL_CLIENT_ID = "CLIENT_ID";

    public static final String ACTION_CONNECT = "CONNECT";
    public static final String ACTION_PUBLISH = "PUBLISH";
    public static final String ACTION_SUBSCRIBE = "SUBSCRIBE";

    public static final String EFFECT_ALLOW = "ALLOW";
    public static final String EFFECT_DENY = "DENY";

    /** 规则主键（UUID） */
    private String id;
    /** 主体类型：USERNAME / CLIENT_ID */
    private String principalType;
    /** 主体值：用户名或 clientId；CONNECT 规则可填 "*" 表示全部主体 */
    private String principal;
    /** 动作：CONNECT / PUBLISH / SUBSCRIBE */
    private String action;
    /** 主题过滤器，支持 ${clientId} / ${username} 占位符；CONNECT 规则为空 */
    private String topicFilter;
    /** 效果：ALLOW / DENY */
    private String effect;
    /** 优先级，数值越小越先匹配 */
    private int priority;
    private boolean enabled = true;
    private String remark;
    private long createTime;
    private long updateTime;
}
