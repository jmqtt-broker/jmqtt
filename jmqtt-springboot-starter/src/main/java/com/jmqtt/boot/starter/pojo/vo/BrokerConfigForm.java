package com.jmqtt.boot.starter.pojo.vo;

import lombok.Data;

import java.util.List;

/** MQTT Broker 配置更新表单：null 字段表示不修改 */
@Data
public class BrokerConfigForm {

    private Boolean anonymous;
    private Integer maximumQos;
    private Integer maximumPacketSize;
    private Integer receiveMaximum;
    private Integer topicAliasMaximum;
    private Boolean enableDownTopicAlias;
    private Integer defaultSessionTimeout;
    private Boolean useServerKeepalive;
    private Integer defaultKeepalive;
    private Integer connectConcurrency;
    private String clientIdPrefix;
    private Long maxOfflineMsgNum;
    private Boolean wildcardSubscriptionAvailable;
    private Boolean subscriptionIdentifierAvailable;
    private Boolean sharedSubscriptionAvailable;
    private Boolean retainAvailable;
    private Integer maxSubscriptionsPerClient;
    private Integer maxSubscriptionLevel;
    private Boolean enableDelayPub;
    private Integer maxDelayPubConcurrency;
    private Boolean aclDefaultAllow;
    private List<String> scramSupportedMechanisms;
    private Integer scramAuthTimeoutSec;

    /** Netty 动态连接参数（对应全局配置路径 netty.*） */
    private Boolean nettyNoDelay;
    private Boolean nettySoKeepAlive;
    private Integer nettyTcpSndBuf;
    private Integer nettyTcpRcvBuf;
    private Boolean nettyPooledByteBufAllocatorEnable;
}
