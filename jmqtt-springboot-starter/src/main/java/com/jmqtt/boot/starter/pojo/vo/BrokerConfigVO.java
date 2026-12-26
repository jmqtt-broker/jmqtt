package com.jmqtt.boot.starter.pojo.vo;

import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthConfig;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.netty.config.NettyConfig;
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
    /** 单客户端最大订阅数 */
    private Integer maxSubscriptionsPerClient;
    /** 订阅主题最大层级数 */
    private Integer maxSubscriptionLevel;
    /** 是否开启延迟发布（$delayed/{seconds}/{topic}） */
    private Boolean enableDelayPub;
    /** 延迟发布最大并发数 */
    private Integer maxDelayPubConcurrency;
    /** ACL 未命中任何规则时的默认策略：true=允许，false=拒绝 */
    private Boolean aclDefaultAllow;
    /** 支持的 SCRAM 认证机制 */
    private List<String> scramSupportedMechanisms;
    /** SCRAM 认证状态超时时间（秒） */
    private Integer scramAuthTimeoutSec;
    /** SCRAM 迭代次数（预留参数） */
    private Integer scramIterations;
    /** SCRAM 盐长度（字节，预留参数） */
    private Integer scramSaltLength;
    /** SCRAM 认证最大尝试次数（预留参数） */
    private Integer scramMaxAttempts;
    /** 外部 HTTP 认证配置 */
    private ExternalAuthVO externalAuth;

    /** 消息统计配置 */
    private MetricsConfigVO metrics;

    /** Netty 动态连接参数：新连接禁用 Nagle 算法 */
    private Boolean nettyNoDelay;
    /** Netty 动态连接参数：新连接开启 TCP 保活 */
    private Boolean nettySoKeepAlive;
    /** Netty 动态连接参数：新连接发送缓冲（字节） */
    private Integer nettyTcpSndBuf;
    /** Netty 动态连接参数：新连接接收缓冲（字节） */
    private Integer nettyTcpRcvBuf;
    /** Netty 动态连接参数：新连接使用池化 ByteBuf 分配器 */
    private Boolean nettyPooledByteBufAllocatorEnable;

    /** Netty 端口及启动期参数（节点级只读展示，需修改 jmqtt.yml 并重启） */
    private NettyStartupConfig nettyStartupConfig;

    /** 启动期配置（只读展示，需修改 jmqtt.yml 并重启） */
    private StartupConfig startupConfig;

    /** 集群配置（节点级只读展示，需修改 jmqtt.yml 并重启） */
    private ClusterInfo clusterConfig;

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
        vo.setMaxSubscriptionsPerClient(b.getMaxSubscriptionsPerClient());
        vo.setMaxSubscriptionLevel(b.getMaxSubscriptionLevel());
        vo.setEnableDelayPub(b.isEnableDelayPub());
        vo.setMaxDelayPubConcurrency(b.getMaxDelayPubConcurrency());
        vo.setAclDefaultAllow(b.getAclDefaultAllow());
        vo.setScramSupportedMechanisms(new ArrayList<>(b.getScram().getSupportedMechanisms()));
        vo.setScramAuthTimeoutSec(b.getScram().getAuthTimeoutSec());
        vo.setScramIterations(b.getScram().getIterations());
        vo.setScramSaltLength(b.getScram().getSaltLength());
        vo.setScramMaxAttempts(b.getScram().getMaxAttempts());
        vo.setExternalAuth(toExternalAuthVO(b.getExternalAuth()));
        vo.setMetrics(toMetricsConfigVO(b.getMetrics()));

        StartupConfig startup = new StartupConfig();
        startup.setBuiltinUser(b.getUser());
        startup.setBuiltinPasswordConfigured(b.getPassword() != null && !b.getPassword().isEmpty());
        BrokerConfig.IgniteRegionConfig regions = b.getIgnite();
        startup.setRegions(List.of(
                toRegion(regions.getHot()),
                toRegion(regions.getWarm()),
                toRegion(regions.getCold()),
                toRegion(regions.getVolatile_())
        ));
        vo.setStartupConfig(startup);

        NettyConfig netty = JmqttContext.getJmqttConfig() == null ? null
                : JmqttContext.getJmqttConfig().getNetty();
        if (netty == null) {
            netty = new NettyConfig();
        }
        vo.setNettyNoDelay(netty.getNoDelay());
        vo.setNettySoKeepAlive(netty.getSoKeepAlive());
        vo.setNettyTcpSndBuf(netty.getTcpSndBuf());
        vo.setNettyTcpRcvBuf(netty.getTcpRcvBuf());
        vo.setNettyPooledByteBufAllocatorEnable(netty.getPooledByteBufAllocatorEnable());

        NettyStartupConfig ns = new NettyStartupConfig();
        ns.setEnableTcp(netty.getEnableTcp());
        ns.setTcpPort(netty.getTcpPort());
        ns.setEnableWebsocket(netty.getEnableWebsocket());
        ns.setWebsocketPort(netty.getWebsocketPort());
        ns.setEnableSslTcp(netty.getEnableSslTcp());
        ns.setSslTcpPort(netty.getSslTcpPort());
        ns.setEnableSslWebsocket(netty.getEnableSslWebsocket());
        ns.setSslWebsocketPort(netty.getSslWebsocketPort());
        ns.setEnableQuic(netty.getEnableQuic());
        ns.setQuicPort(netty.getQuicPort());
        ns.setQuicMaxStreams(netty.getQuicMaxStreams());
        ns.setQuicMaxStreamData(netty.getQuicMaxStreamData());
        ns.setTcpBackLog(netty.getTcpBackLog());
        ns.setUseEpoll(netty.getUseEpoll());
        vo.setNettyStartupConfig(ns);

        ClusterConfig cluster = JmqttContext.getJmqttConfig() == null ? null
                : JmqttContext.getJmqttConfig().getCluster();
        if (cluster == null) {
            cluster = new ClusterConfig();
        }
        ClusterInfo ci = new ClusterInfo();
        ci.setCurrentNodeName(cluster.getCurrentNodeName());
        ci.setRole(cluster.getRole() == null ? null : String.valueOf(cluster.getRole()));
        ci.setLocalAddress(cluster.getLocalAddress());
        ci.setPort(cluster.getPort());
        ci.setCommunicationPort(cluster.getCommunicationPort());
        ci.setLocalPortRange(cluster.getLocalPortRange());
        ci.setCommunicationPortRange(cluster.getCommunicationPortRange());
        ci.setAdvertisedAddress(cluster.getAdvertisedAddress());
        ci.setAdvertisedPort(cluster.getAdvertisedPort());
        ci.setAdvertisedCommunicationPort(cluster.getAdvertisedCommunicationPort());
        ci.setSeedNodes(cluster.getSeedNodes());
        ci.setNodeStoragePath(cluster.getNodeStoragePath());
        ci.setIgniteLogEnabled(cluster.getIgniteLogEnabled());
        ci.setCleanStorageOnStart(cluster.getCleanStorageOnStart());
        vo.setClusterConfig(ci);
        return vo;
    }

    private static ExternalAuthVO toExternalAuthVO(ExternalAuthConfig c) {
        ExternalAuthVO vo = new ExternalAuthVO();
        if (c == null) {
            return vo;
        }
        vo.setEnabled(c.isEnabled());
        vo.setUrl(c.getUrl());
        vo.setMode(c.getMode());
        vo.setFailPolicy(c.getFailPolicy());
        vo.setBodyTemplate(c.getBodyTemplate());
        vo.setConnectTimeoutMs(c.getConnectTimeoutMs());
        vo.setResponseTimeoutMs(c.getResponseTimeoutMs());
        vo.setLeaseTimeoutMs(c.getLeaseTimeoutMs());
        vo.setRetries(c.getRetries());
        vo.setPoolMaxTotal(c.getPoolMaxTotal());
        vo.setPoolMaxPerRoute(c.getPoolMaxPerRoute());
        vo.setIdleTimeoutMs(c.getIdleTimeoutMs());
        vo.setMaxConnLifeMs(c.getMaxConnLifeMs());
        vo.setValidateAfterInactivityMs(c.getValidateAfterInactivityMs());
        vo.setTlsInsecureSkipVerify(c.isTlsInsecureSkipVerify());
        vo.setCacheEnabled(c.isCacheEnabled());
        vo.setCacheSuccessTtlSec(c.getCacheSuccessTtlSec());
        vo.setCacheDenyTtlSec(c.getCacheDenyTtlSec());
        vo.setCacheMaxSize(c.getCacheMaxSize());
        List<HeaderVO> headers = new ArrayList<>();
        if (c.getHeaders() != null) {
            for (ExternalAuthConfig.Header h : c.getHeaders()) {
                if (h == null || h.getName() == null) continue;
                HeaderVO hv = new HeaderVO();
                hv.setName(h.getName());
                boolean configured = h.getValue() != null && !h.getValue().isEmpty();
                hv.setValue(h.getValue() == null ? "" : h.getValue());
                hv.setConfigured(configured);
                headers.add(hv);
            }
        }
        vo.setHeaders(headers);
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

    /** 外部 HTTP 认证配置（请求头值明文回显） */
    @Data
    public static class ExternalAuthVO {
        private Boolean enabled;
        private String url;
        private String mode;
        private String failPolicy;
        private List<HeaderVO> headers;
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
    public static class HeaderVO {
        private String name;
        private String value;
        private Boolean configured;
    }

    @Data
    public static class StartupConfig {
        private String builtinUser;
        private Boolean builtinPasswordConfigured;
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

    /** Netty 端口及启动期参数，仅只读展示 */
    @Data
    public static class NettyStartupConfig {
        private Boolean enableTcp;
        private Integer tcpPort;
        private Boolean enableWebsocket;
        private Integer websocketPort;
        private Boolean enableSslTcp;
        private Integer sslTcpPort;
        private Boolean enableSslWebsocket;
        private Integer sslWebsocketPort;
        private Boolean enableQuic;
        private Integer quicPort;
        private Long quicMaxStreams;
        private Long quicMaxStreamData;
        private Integer tcpBackLog;
        private Boolean useEpoll;
    }

    /** 集群节点级启动参数，仅只读展示 */
    @Data
    public static class ClusterInfo {
        private String currentNodeName;
        private String role;
        private String localAddress;
        private Integer port;
        private Integer communicationPort;
        private Integer localPortRange;
        private Integer communicationPortRange;
        private String advertisedAddress;
        private Integer advertisedPort;
        private Integer advertisedCommunicationPort;
        private List<String> seedNodes;
        private String nodeStoragePath;
        private Boolean igniteLogEnabled;
        private Boolean cleanStorageOnStart;
    }

    /** 消息统计配置 */
    @Data
    public static class MetricsConfigVO {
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

    private static MetricsConfigVO toMetricsConfigVO(BrokerConfig.MetricsConfig m) {
        MetricsConfigVO vo = new MetricsConfigVO();
        if (m == null) {
            return vo;
        }
        vo.setEnabled(m.isEnabled());
        vo.setPersist(m.isPersist());
        vo.setTickIntervalSec(m.getTickIntervalSec());
        vo.setFlushIntervalSec(m.getFlushIntervalSec());
        vo.setHistorySeconds(m.getHistorySeconds());
        vo.setClientTtlSec(m.getClientTtlSec());
        vo.setSubscriptionTtlSec(m.getSubscriptionTtlSec());
        vo.setMaxTrackedClients(m.getMaxTrackedClients());
        vo.setMaxTrackedSubscriptions(m.getMaxTrackedSubscriptions());
        vo.setIncludeResendInDownlink(m.isIncludeResendInDownlink());
        return vo;
    }
}
