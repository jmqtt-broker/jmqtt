package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

/** 客户端会话列表项（数据来源：集群 sessionCache） */
@Getter
@Setter
public class ClientVO {

    private String clientId;

    private String username;

    /** 协议版本展示值：3.1 / 3.1.1 / 5.0 */
    private String protocolVersion;

    private Integer version;

    /** ONLINE / OFFLINE / EXPIRED */
    private String status;

    /** 上线时间（毫秒时间戳） */
    private Long onlineTime;

    /** 离线时间（毫秒时间戳） */
    private Long offlineTime;

    /** 过期时间（毫秒时间戳） */
    private Long expireTime;

    private Boolean cleanStart;

    private Integer keepalive;

    private String address;

    private String brokerId;
}
