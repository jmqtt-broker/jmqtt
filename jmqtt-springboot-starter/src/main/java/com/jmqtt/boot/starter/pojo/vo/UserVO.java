package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

/** 用户列表/详情，绝不返回任何密码 hash 或 salt */
@Getter
@Setter
public class UserVO {

    private String username;

    private boolean enabled;

    private boolean superuser;

    /** 是否为 yml 配置的默认账户（完全只读） */
    private boolean builtin;

    private String remark;

    private long createTime;

    private long updateTime;
}
