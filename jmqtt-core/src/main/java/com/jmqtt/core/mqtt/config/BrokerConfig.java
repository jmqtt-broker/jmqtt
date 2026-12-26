package com.jmqtt.core.mqtt.config;

import com.jmqtt.core.cluster.PersistRegion;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthConfig;
import io.netty.handler.codec.mqtt.MqttQoS;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
public class BrokerConfig {

    private Boolean anonymous = false;
    private String user = "jmqtt";
    private String password = "jmqtt";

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
    // 单个客户端最大订阅数，默认 50
    private Integer maxSubscriptionsPerClient = 50;
    // 订阅主题最大层级数（按 / 分隔），默认 20
    private Integer maxSubscriptionLevel = 20;
    // 支持的最大QOS等级
    private Integer maximumQos = MqttQoS.EXACTLY_ONCE.value();

    // CONNECT 全局并发处理上限，防止重连风暴压垮 broker，默认 2000
    private Integer connectConcurrency = 2000;

    // 是否开启延迟发布（$delayed/{seconds}/{topic}），默认开启
    private boolean enableDelayPub = true;
    // 延迟发布最大并发数，超过直接丢弃
    private Integer maxDelayPubConcurrency = 65535;

    // ACL 未命中任何规则时的默认策略：true=允许（向后兼容），false=拒绝
    private Boolean aclDefaultAllow = true;

    // SCRAM 增强认证配置
    private ScramConfig scram = new ScramConfig();

    // 外部 HTTP 连接认证配置（集群同步）
    private ExternalAuthConfig externalAuth = new ExternalAuthConfig();

    // Ignite DataRegion 内存与持久化配置
    private IgniteRegionConfig ignite = new IgniteRegionConfig();

    // 消息统计配置（集群同步）
    private MetricsConfig metrics = new MetricsConfig();

    @Getter
    @Setter
    @NoArgsConstructor
    public static class MetricsConfig {
        /** 统计总开关，关闭后热路径直接 return，已有累计保留 */
        private boolean enabled = true;
        /** 累计是否持久化到 COLD 区 */
        private boolean persist = true;
        /** 速率窗口 tick 间隔（秒） */
        private Integer tickIntervalSec = 1;
        /** 累计增量落盘周期（秒） */
        private Integer flushIntervalSec = 5;
        /** 趋势环形缓冲长度（秒） */
        private Integer historySeconds = 60;
        /** 客户端维度空闲淘汰时间（秒） */
        private Integer clientTtlSec = 300;
        /** 订阅维度空闲淘汰时间（秒） */
        private Integer subscriptionTtlSec = 300;
        /** 客户端维度跟踪软上限 */
        private Integer maxTrackedClients = 50_000;
        /** 订阅维度跟踪软上限 */
        private Integer maxTrackedSubscriptions = 100_000;
        /** 重连补发是否并入下行统计，默认 false 独立统计 */
        private boolean includeResendInDownlink = false;
    }

    @Getter
    @Setter
    @NoArgsConstructor
    public static class IgniteRegionConfig {
        /** 热数据区：在线 session、subscription（默认 4GB，持久化，由 MaxDirectMemorySize 兜底上限） */
        private RegionDef hot = RegionDef.of(PersistRegion.HOT.getName(), 4L * 1024 * 1024 * 1024L, "LRU", true, "LOG_ONLY");
        /** 温数据区：userStore、configSync（默认 256MB，持久化） */
        private RegionDef warm = RegionDef.of(PersistRegion.WARM.getName(), 256L * 1024 * 1024L, "LRU", true, "FSYNC");
        /** 冷数据区：retain、will、offlineMsg、webSession、scheduleTask、metrics 累计（默认 128MB，持久化） */
        private RegionDef cold = RegionDef.of(PersistRegion.COLD.getName(), 128L * 1024 * 1024L, "LRU", true, "FSYNC");
        /** 易失区：clusterMsg 点对点临时消息（默认 16MB，不持久化） */
        private RegionDef volatile_ = RegionDef.of(PersistRegion.VOLATILE.getName(), 16L * 1024 * 1024L, "LRU", false, "LOG_ONLY");

        @Getter
        @Setter
        @NoArgsConstructor
        public static class RegionDef {
            /** DataRegion 名称 */
            private String name;
            /** 最大内存（字节） */
            private long maxSize;
            /** 驱逐策略：LRU / LFU */
            private String evictionMode;
            /** 是否开启 Ignite 原生持久化 */
            private boolean persistenceEnabled;
            /** WAL 模式：FSYNC / LOG_ONLY / BACKGROUND */
            private String walMode;

            public static RegionDef of(String name, long maxSize, String evictionMode, boolean persistenceEnabled, String walMode) {
                RegionDef def = new RegionDef();
                def.setName(name);
                def.setMaxSize(maxSize);
                def.setEvictionMode(evictionMode);
                def.setPersistenceEnabled(persistenceEnabled);
                def.setWalMode(walMode);
                return def;
            }
        }
    }

}
