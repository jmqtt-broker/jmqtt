package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.config.BrokerConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.Ignition;
import org.apache.ignite.cluster.BaselineNode;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.AddressResolver;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Ignite 实例启动与集群激活。
 *
 * <p>职责单一：构建 IgniteConfiguration（Discovery / Communication SPI、DataStorage、
 * baseline）、启动 Ignite 实例、激活集群并返回。缓存定义、CQ 注册、消息分发均不在本类。
 *
 * <p>从 JmqttCluster 拆出时仅搬位置，SPI 参数、超时值、baseline 逻辑原样保留。
 */
@Slf4j
public final class IgniteBootstrap {

    private IgniteBootstrap() {
    }

    public static Ignite start(ClusterConfig clusterCfg, BrokerConfig brokerConfig) throws Exception {
        boolean igniteLogEnabled = Boolean.TRUE.equals(clusterCfg.getIgniteLogEnabled());
        System.setProperty("IGNITE_QUIET", String.valueOf(!igniteLogEnabled));
        System.setProperty("java.net.preferIPv4Stack", "true");

        IgniteConfiguration cfg = new IgniteConfiguration();
        cfg.setIgniteInstanceName(clusterCfg.getCurrentNodeName());
        cfg.setConsistentId(clusterCfg.getCurrentNodeName());
        cfg.setLocalHost(clusterCfg.getLocalAddress());
        cfg.setGridLogger(igniteLogEnabled
                ? new Slf4jIgniteLogger(IgniteBootstrap.class)
                : new org.apache.ignite.logger.NullLogger());

        Map<String, Object> userAttrs = new HashMap<>();
        userAttrs.put("jmqtt.role", clusterCfg.getRole().name());
        userAttrs.put("jmqtt.brokerId", clusterCfg.getCurrentNodeName());
        cfg.setUserAttributes(userAttrs);
        cfg.setIncludeEventTypes(
                org.apache.ignite.events.EventType.EVT_NODE_JOINED,
                org.apache.ignite.events.EventType.EVT_NODE_LEFT,
                org.apache.ignite.events.EventType.EVT_NODE_FAILED);

        // Docker/NAT 部署：把容器内地址翻译成宿主机可达地址，避免节点广播 172.x 内网 IP。
        AddressResolver addressResolver = clusterCfg.buildAddressResolver();
        if (addressResolver != null) {
            log.info("[IgniteBootstrap] AddressResolver enabled: {}:{} -> {}:{}, {}:{} -> {}:{}",
                    clusterCfg.getLocalAddress(), clusterCfg.getPort(),
                    clusterCfg.getAdvertisedAddress(), clusterCfg.getAdvertisedPort(),
                    clusterCfg.getLocalAddress(), clusterCfg.getCommunicationPort(),
                    clusterCfg.getAdvertisedAddress(), clusterCfg.getAdvertisedCommunicationPort());
        }

        TcpDiscoverySpi discovery = new TcpDiscoverySpi();
        discovery.setLocalAddress(clusterCfg.getLocalAddress());
        discovery.setLocalPort(clusterCfg.getPort());
        discovery.setLocalPortRange(clusterCfg.getLocalPortRange());
        if (addressResolver != null) {
            discovery.setAddressResolver(addressResolver);
        }
        discovery.setReconnectCount(1);
        discovery.setJoinTimeout(1_000);
        discovery.setNetworkTimeout(3_000);
        discovery.setSocketTimeout(3_000);
        discovery.setAckTimeout(500);
        discovery.setMaxAckTimeout(5_000);
        discovery.setConnectionRecoveryTimeout(3_000);
        TcpDiscoveryVmIpFinder ipFinder = new TcpDiscoveryVmIpFinder();
        ipFinder.setAddresses(clusterCfg.getSeedNodes());
        discovery.setIpFinder(ipFinder);
        cfg.setDiscoverySpi(discovery);
        cfg.setDiscoveryStartupDelay(2_000);

        TcpCommunicationSpi commSpi = new TcpCommunicationSpi();
        commSpi.setLocalAddress(clusterCfg.getLocalAddress());
        commSpi.setLocalPort(clusterCfg.getCommunicationPort());
        commSpi.setLocalPortRange(clusterCfg.getCommunicationPortRange());
        if (addressResolver != null) {
            commSpi.setAddressResolver(addressResolver);
        }
        commSpi.setConnectTimeout(3_000);
        commSpi.setTcpNoDelay(true);
        commSpi.setMessageQueueLimit(1024);
        cfg.setCommunicationSpi(commSpi);

        DataStorageConfiguration dsCfg = new DataStorageConfiguration();
        dsCfg.setDefaultDataRegionConfiguration(defaultDataRegion());
        dsCfg.setDataRegionConfigurations(
                dataRegionCfg(brokerConfig.getIgnite().getHot()),
                dataRegionCfg(brokerConfig.getIgnite().getWarm()),
                dataRegionCfg(brokerConfig.getIgnite().getCold()),
                dataRegionCfg(brokerConfig.getIgnite().getVolatile_())
        );
        String nodeDir = clusterCfg.getNodeStoragePath();
        String storagePath = nodeDir + "/db";
        String workDir = nodeDir + "/work";
        if (Boolean.TRUE.equals(clusterCfg.getCleanStorageOnStart())) {
            cleanDirIfExists(nodeDir);
            log.info("[IgniteBootstrap] Cleaned node data dir: {}", nodeDir);
        }
        Files.createDirectories(Paths.get(nodeDir));
        dsCfg.setStoragePath(storagePath);
        cfg.setWorkDirectory(workDir);
        cfg.setDataStorageConfiguration(dsCfg);

        Ignite cluster = Ignition.start(cfg);

        try {
            if (cluster.cluster().state() != org.apache.ignite.cluster.ClusterState.ACTIVE) {
                cluster.cluster().state(org.apache.ignite.cluster.ClusterState.ACTIVE);
                log.info("[IgniteBootstrap] Cluster activated");
            }
            // 开启原生持久化后 Ignite 启用 baseline topology：只有 baseline 内的节点才持有分区。
            // 后加入节点若不在 baseline（auto-adjust 默认关闭）就不会分配分区，
            // retain/will/offlineMsg 等持久化分区缓存无法 rebalance 到新节点。
            // 订阅缓存已放非持久化 hot 区，不受 baseline 影响，仅靠 REPLICATED rebalance 同步。
            // 这里在激活后把所有在线 server 节点显式纳入 baseline。
            // 注意：auto-adjust 与手动 setBaselineTopology 互斥，不能同时开启，
            // 否则 setBaselineTopology 抛 BaselineAdjustForbiddenException。这里只走手动路径。
            Collection<BaselineNode> currentBaseline = cluster.cluster().currentBaselineTopology();
            Set<Object> baselineIds = currentBaseline == null ? Collections.emptySet()
                    : currentBaseline.stream().map(BaselineNode::consistentId).collect(Collectors.toSet());
            Collection<ClusterNode> onlineNodes = cluster.cluster().nodes();
            Set<Object> onlineIds = onlineNodes.stream().map(ClusterNode::consistentId).collect(Collectors.toSet());
            if (!baselineIds.equals(onlineIds)) {
                // 清理 baseline 中已离线的节点（如残留的 5705），否则它持有的分区 owner 全部离开，
                // PARTITIONED 缓存访问会抛 "all partition owners have left the grid"。
                cluster.cluster().setBaselineTopology(onlineNodes);
            }
        } catch (Exception e) {
            log.warn("[IgniteBootstrap] Failed to activate cluster / update baseline topology", e);
        }
        return cluster;
    }

    private static DataRegionConfiguration defaultDataRegion() {
        DataRegionConfiguration def = new DataRegionConfiguration();
        def.setName("default");
        def.setMaxSize(1024L * 1024L * 256L);
        def.setPersistenceEnabled(false);
        return def;
    }

    private static DataRegionConfiguration dataRegionCfg(BrokerConfig.IgniteRegionConfig.RegionDef def) {
        DataRegionConfiguration cfg = new DataRegionConfiguration();
        cfg.setName(def.getName());
        cfg.setMaxSize(def.getMaxSize());
        cfg.setPersistenceEnabled(def.isPersistenceEnabled());
        cfg.setEvictionThreshold(0.9);
        return cfg;
    }

    private static void cleanDirIfExists(String dir) {
        try {
            Path p = Paths.get(dir);
            if (Files.exists(p)) {
                Files.walk(p)
                        .sorted(Comparator.reverseOrder())
                        .forEach(path -> {
                            try {
                                Files.deleteIfExists(path);
                            } catch (IOException ignored) {
                            }
                        });
            }
        } catch (Exception e) {
            log.warn("[IgniteBootstrap] Failed to clean dir: {}", dir, e);
        }
    }
}
