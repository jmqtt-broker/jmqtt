package com.jmqtt.boot.starter.pojo.vo;

import com.jmqtt.core.mqtt.config.BrokerConfig;
import lombok.Data;

import java.util.ArrayList;
import java.util.List;

/** MQTT Broker 配置：可在线调整的运行参数 + 仅启动期生效的只读参数 */
@Data
public class BrokerConfigVO {

    /** 是否允许匿名连接 */
    private Boolean anonymous;
    /** 允许的最大 QoS：0 / 1 / 2 */
    private Integer maximumQos;
    /** 服务端允许的最大报文长度（字节） */
    private Integer maximumPacketSize;
    /** 服务端可同时处理的非 QoS 0 最大消息数 */
    private Integer receiveMaximum;
    /** 每个连接允许的最大主题别名数 */
    private Integer topicAliasMaximum;
    /** 是否开启下行方向主题别名映射 */
    private Boolean enableDownTopicAlias;
    /** 客户端默认会话超时时间（秒） */
    private Integer defaultSessionTimeout;
    /** 是否使用服务端默认心跳周期 */
    private Boolean useServerKeepalive;
    /** 服务端默认心跳周期（秒） */
    private Integer defaultKeepalive;
    /** CONNECT 全局并发处理上限 */
    private Integer connectConcurrency;
    /** 服务端生成 clientId 的默认前缀 */
    private String clientIdPrefix;
    /** 单客户端最大离线消息数 */
    private Long maxOfflineMsgNum;
    /** 是否支持通配符订阅 */
    private Boolean wildcardSubscriptionAvailable;
    /** 是否支持订阅标识符 */
    private Boolean subscriptionIdentifierAvailable;
    /** 是否支持共享订阅 */
    private Boolean sharedSubscriptionAvailable;
    /** 是否支持保留消息 */
    private Boolean retainAvailable;
    /** 是否开启延迟发布（$delayed/{seconds}/{topic}） */
    private Boolean enableDelayPub;
    /** 延迟发布最大并发数 */
    private Integer maxDelayPubConcurrency;
    /** 支持的 SCRAM 认证机制 */
    private List<String> scramSupportedMechanisms;
    /** SCRAM 认证状态超时时间（秒） */
    private Integer scramAuthTimeoutSec;

    /** 启动期配置（只读展示，需修改 jmqtt.yml 并重启） */
    private StartupConfig startupConfig;

    public static BrokerConfigVO of(BrokerConfig b) {
        BrokerConfigVO vo = new BrokerConfigVO();
        vo.setAnonymous(b.getAnonymous());
        vo.setMaximumQos(b.getMaximumQos());
        vo.setMaximumPacketSize(b.getMaximumPacketSize());
        vo.setReceiveMaximum(b.getReceiveMaximum());
        vo.setTopicAliasMaximum(b.getTopicAliasMaximum());
        vo.setEnableDownTopicAlias(b.isEnableDownTopicAlias());
        vo.setDefaultSessionTimeout(b.getDefaultSessionTimeout());
        vo.setUseServerKeepalive(b.isUseServerKeepalive());
        vo.setDefaultKeepalive(b.getDefaultKeepalive());
        vo.setConnectConcurrency(b.getConnectConcurrency());
        vo.setClientIdPrefix(b.getClientIdPrefix());
        vo.setMaxOfflineMsgNum(b.getMaxOfflineMsgNum());
        vo.setWildcardSubscriptionAvailable(b.getWildcardSubscriptionAvailable());
        vo.setSubscriptionIdentifierAvailable(b.getSubscriptionIdentifierAvailable());
        vo.setSharedSubscriptionAvailable(b.getSharedSubscriptionAvailable());
        vo.setRetainAvailable(b.getRetainAvailable());
        vo.setEnableDelayPub(b.isEnableDelayPub());
        vo.setMaxDelayPubConcurrency(b.getMaxDelayPubConcurrency());
        vo.setScramSupportedMechanisms(new ArrayList<>(b.getScram().getSupportedMechanisms()));
        vo.setScramAuthTimeoutSec(b.getScram().getAuthTimeoutSec());

        StartupConfig startup = new StartupConfig();
        startup.setBuiltinUser(b.getUser());
        startup.setBuiltinPasswordConfigured(b.getPassword() != null && !b.getPassword().isEmpty());
        startup.setScramIterations(b.getScram().getIterations());
        startup.setScramSaltLength(b.getScram().getSaltLength());
        startup.setScramMaxAttempts(b.getScram().getMaxAttempts());
        BrokerConfig.IgniteRegionConfig regions = b.getIgnite();
        startup.setRegions(List.of(
                toRegion(regions.getHot()),
                toRegion(regions.getWarm()),
                toRegion(regions.getCold()),
                toRegion(regions.getVolatile_())
        ));
        vo.setStartupConfig(startup);
        return vo;
    }

    private static RegionDefVO toRegion(BrokerConfig.IgniteRegionConfig.RegionDef def) {
        RegionDefVO vo = new RegionDefVO();
        if (def != null) {
            vo.setName(def.getName());
            vo.setMaxSizeMb(def.getMaxSize() / 1024 / 1024);
            vo.setPersistenceEnabled(def.isPersistenceEnabled());
            vo.setEvictionMode(def.getEvictionMode());
            vo.setWalMode(def.getWalMode());
        }
        return vo;
    }

    @Data
    public static class StartupConfig {
        private String builtinUser;
        private Boolean builtinPasswordConfigured;
        private Integer scramIterations;
        private Integer scramSaltLength;
        private Integer scramMaxAttempts;
        private List<RegionDefVO> regions;
    }

    @Data
    public static class RegionDefVO {
        private String name;
        private Long maxSizeMb;
        private Boolean persistenceEnabled;
        private String evictionMode;
        private String walMode;
    }
}
