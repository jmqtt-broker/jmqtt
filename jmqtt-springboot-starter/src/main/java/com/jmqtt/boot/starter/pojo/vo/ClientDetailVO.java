package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

import java.util.List;

/** 客户端会话详情（数据来源：集群 sessionCache + 订阅缓存 + 遗嘱缓存 + broker 配置） */
@Getter
@Setter
public class ClientDetailVO extends ClientVO {

    private List<SubscriptionVO> subscriptions;

    /** 遗嘱消息，未设置时为 null */
    private WillMessageVO willMessage;

    /** MQTT 5 连接属性，MQTT 3.x 且无属性时为 null */
    private ConnectionPropsVO connectionProps;

    @Getter
    @Setter
    public static class SubscriptionVO {
        private String topic;
        private int qos;
        private Boolean noLocal;
        private Boolean retainAsPublished;
        private Integer retainHandling;
        private Integer subscriptionIdentifier;
    }

    @Getter
    @Setter
    public static class UserPropertyVO {
        private String key;
        private String value;

        public UserPropertyVO() {
        }

        public UserPropertyVO(String key, String value) {
            this.key = key;
            this.value = value;
        }
    }

    @Getter
    @Setter
    public static class WillMessageVO {
        private String topic;
        private String payload;
        private int qos;
        private boolean retain;
        private boolean payloadFormatIndicator;
        private int willDelayInterval;
        private long messageExpiryInterval;
        private String contentType;
        private String responseTopic;
        private String correlationData;
        private List<UserPropertyVO> userProperties;
    }

    @Getter
    @Setter
    public static class ConnectionPropsVO {
        /** MQTT 5 CONNECT 属性 SESSION_EXPIRY_INTERVAL，未上报时为 0 */
        private long sessionExpiryInterval;
        private int receiveMaximum;
        private long maximumPacketSize;
        private int topicAliasMaximum;
        private boolean requestResponseInfo;
        private boolean requestProblemInfo;
        /** 以下为 broker 服务端功能开关 */
        private boolean retainAvailable;
        private boolean wildcardSubscriptionAvailable;
        private boolean sharedSubscriptionAvailable;
        private boolean subscriptionIdentifierAvailable;
        private List<UserPropertyVO> userProperties;
    }
}
