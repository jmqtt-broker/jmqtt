package com.jmqtt.core.mqtt.config;

import com.jmqtt.core.mqtt.auth.AuthUser;
import io.netty.handler.codec.mqtt.MqttQoS;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.List;

@Getter
@Setter
@NoArgsConstructor
public class BrokerConfig {

    private Boolean anonymous = false;
    private String user = "jmqtt";
    private String password = "jmqtt";

    private List<AuthUser> users;

    // 单个客户端最大离线消息数，默认100条
    private Long maxOfflineMsgNum = 100L;

    // 客户端默认会话超时时间，3600秒
    private Integer defaultSessionTimeout = 3600;

    // 是否使用服务端默认的心跳周期
    private boolean useServerKeepalive = false;
    private int defaultKeepalive = 60;
    // 服务端能同时处理的非qos0最大消息数
    private Integer receiveMaximum = 65535;
    // 服务端能处理的最大packet长度，默认10M，mqtt协议报文最大长度为256M
    private Integer maximumPacketSize = 1024 * 1024 * 10;
    // 主题别名最大值
    private Integer topicAliasMaximum = 100;
    // 是否开启下行方向主题别名映射
    private boolean enableDownTopicAlias = true;
    // 服务端生成的clientId默认前缀
    private String clientIdPrefix = "JMQTT_CLIENT_ID_";
    // 是否支持通配符订阅
    private Boolean wildcardSubscriptionAvailable = true;
    // 是否支持订阅标识符
    private Boolean subscriptionIdentifierAvailable = true;
    // 是否支持共享订阅
    private Boolean sharedSubscriptionAvailable = true;
    // 是否支持保留消息
    private Boolean retainAvailable = true;
    // 支持的最大QOS等级
    private Integer maximumQos = MqttQoS.EXACTLY_ONCE.value();

    // CONNECT 全局并发处理上限，防止重连风暴压垮 broker，默认 2000
    private Integer connectConcurrency = 2000;

    // 是否开启延迟发布（$delayed/{seconds}/{topic}），默认开启
    private boolean enableDelayPub = true;
    // 延迟发布最大并发数，超过直接丢弃
    private Integer maxDelayPubConcurrency = 65535;

    // SCRAM 增强认证配置
    private ScramConfig scram = new ScramConfig();

}
