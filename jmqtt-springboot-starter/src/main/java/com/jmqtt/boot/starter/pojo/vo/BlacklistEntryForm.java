package com.jmqtt.boot.starter.pojo.vo;

import lombok.Data;

/** 黑名单规则新建/编辑表单 */
@Data
public class BlacklistEntryForm {

    private String type;
    private String value;
    private Boolean enabled = true;
    /** 过期时间戳（毫秒），0 表示永久 */
    private Long expireAt;
    private String reason;
}
