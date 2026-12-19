package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class UserCreateForm {

    private String username;

    /**
     * 明文密码。后端用明文派生 MQTT SCRAM hash，同时计算 md5 存 passwordMd5。
     * 注意：登录接口传的是 md5，创建/改密码接口传明文，两者用途不同。
     */
    private String password;

    private boolean superuser;

    private String remark;
}
