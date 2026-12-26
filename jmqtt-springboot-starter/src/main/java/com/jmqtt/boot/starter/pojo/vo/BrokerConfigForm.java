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

    /** 外部 HTTP 认证配置（null 表示不修改该分组） */
    private ExternalAuthForm externalAuth;

    /** 消息统计配置（null 表示不修改该分组） */
    private MetricsConfigForm metrics;

    /** Netty 动态连接参数（对应全局配置路径 netty.*） */
    private Boolean nettyNoDelay;
    private Boolean nettySoKeepAlive;
    private Integer nettyTcpSndBuf;
    private Integer nettyTcpRcvBuf;
    private Boolean nettyPooledByteBufAllocatorEnable;

    /** 外部 HTTP 认证更新表单：null 字段表示不修改 */
    @Data
    public static class ExternalAuthForm {
        private Boolean enabled;
        private String url;
        private String mode;
        private String failPolicy;
        private List<HeaderForm> headers;
        private String bodyTemplate;
        private Integer connectTimeoutMs;
        private Integer responseTimeoutMs;
        private Integer leaseTimeoutMs;
        private Integer retries;
        private Integer poolMaxTotal;
        private Integer poolMaxPerRoute;
        private Long idleTimeoutMs;
        private Long maxConnLifeMs;
        private Integer validateAfterInactivityMs;
        private Boolean tlsInsecureSkipVerify;
        private Boolean cacheEnabled;
        private Integer cacheSuccessTtlSec;
        private Integer cacheDenyTtlSec;
        private Integer cacheMaxSize;
    }

    @Data
    public static class HeaderForm {
        private String name;
        private String value;
    }

    /** 消息统计更新表单：null 字段表示不修改 */
    @Data
    public static class MetricsConfigForm {
        private Boolean enabled;
        private Boolean persist;
        private Integer tickIntervalSec;
        private Integer flushIntervalSec;
        private Integer historySeconds;
        private Integer clientTtlSec;
        private Integer subscriptionTtlSec;
        private Integer maxTrackedClients;
        private Integer maxTrackedSubscriptions;
        private Boolean includeResendInDownlink;
    }
}
