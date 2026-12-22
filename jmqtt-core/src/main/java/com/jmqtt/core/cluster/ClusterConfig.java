package com.jmqtt.core.cluster;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.config.LocalConfig;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.ignite.configuration.AddressResolver;
import org.apache.ignite.configuration.BasicAddressResolver;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
@LocalConfig
public class ClusterConfig {

    private String clusterName = "JMQTT-CLUSTER";

    private String currentNodeName;

    private Role role = Role.worker;

    private String localAddress;

    /**
     * Discovery 端口（节点发现、加入、故障检测）
     */
    private Integer port = 5701;

    /**
     * Communication 端口（缓存 rebalance、跨节点消息、分布式操作）。
     * 不配置时兼容旧行为：自动取 discovery 端口 + 1。
     */
    private Integer communicationPort;

    public Integer getCommunicationPort() {
        return communicationPort != null ? communicationPort : port + 1;
    }

    /**
     * Discovery 端口探测范围，默认 0（只绑定单个端口，不自动递增）。
     * Docker 固定端口映射下必须为 0，否则 Ignite 递增端口会越过宿主映射导致节点失联。
     * 注意：同机多节点需各自显式配置不同的 port，不能依赖自动递增。
     */
    private Integer localPortRange = 0;

    /**
     * Communication 端口探测范围，默认 0（只绑定单个端口，不自动递增）。
     * 同机多节点需各自显式配置不同的 communicationPort。
     */
    private Integer communicationPortRange = 0;

    /**
     * 对外宣告地址（Docker 宿主机 IP / NAT 外部 IP）。
     * 不配置时不启用 AddressResolver，节点广播容器内网地址，适用于同网段直接互通的部署。
     * 配置后，discovery 与 communication 两个 SPI 都会挂上 resolver，
     * 把「容器内地址:容器内端口」翻译为「对外地址:对外端口」。
     */
    private String advertisedAddress;

    /**
     * 对外宣告的 discovery 端口（Docker 宿主映射端口），默认等于 port。
     */
    private Integer advertisedPort;

    /**
     * 对外宣告的 communication 端口（Docker 宿主映射端口），默认等于 communicationPort。
     */
    private Integer advertisedCommunicationPort;

    public Integer getAdvertisedPort() {
        return advertisedPort != null ? advertisedPort : port;
    }

    public Integer getAdvertisedCommunicationPort() {
        return advertisedCommunicationPort != null ? advertisedCommunicationPort : getCommunicationPort();
    }

    /**
     * 构造 Ignite AddressResolver。未配置 advertisedAddress 时返回 null（不启用）。
     */
    public AddressResolver buildAddressResolver() {
        if (StrUtil.isBlank(advertisedAddress)) {
            return null;
        }
        String internalHost = getLocalAddress();
        String externalHost = advertisedAddress.trim();
        Map<String, String> mapping = new HashMap<>();
        mapping.put(internalHost + ":" + port, externalHost + ":" + getAdvertisedPort());
        mapping.put(internalHost + ":" + getCommunicationPort(),
                externalHost + ":" + getAdvertisedCommunicationPort());
        try {
            return new BasicAddressResolver(mapping);
        } catch (UnknownHostException e) {
            throw new IllegalStateException("[JmqttCluster] Invalid advertisedAddress: " + externalHost, e);
        }
    }

    private List<String> seedNodes;

    private String nodeDataPath;

    private Boolean igniteLogEnabled = false;

    private Boolean cleanStorageOnStart = false;

    public String getLocalAddress() {
        if (StrUtil.isBlank(localAddress)) {
            try {
                this.localAddress = InetAddress.getLocalHost().getHostAddress();
            } catch (UnknownHostException e) {
                this.localAddress = "127.0.0.1";
            }
        }
        return localAddress;
    }

    public List<String> getSeedNodes() {
        if (seedNodes == null || seedNodes.isEmpty()) {
            this.seedNodes = List.of(getLocalAddress() + ":" + port);
        } else {
            String localAddr = getLocalAddress();
            if (!localAddr.equals("127.0.0.1") && !localAddr.equals("localhost")) {
                List<String> fixed = new ArrayList<>(seedNodes.size());
                boolean changed = false;
                for (String node : seedNodes) {
                    String replaced = node.replaceFirst("^(127\\.0\\.0\\.1|localhost)(:|$)", localAddr + "$2");
                    if (!replaced.equals(node)) changed = true;
                    fixed.add(replaced);
                }
                if (changed) this.seedNodes = fixed;
            }
        }
        return seedNodes;
    }

    public String getCurrentNodeName() {
        if (StrUtil.isBlank(currentNodeName)) {
            this.currentNodeName = "JMQTT-CLUSTER-NODE-" + (StrUtil.isBlank(advertisedAddress) ? getLocalAddress() : advertisedAddress) + "_" + port;
        }
        return currentNodeName;
    }

    public String getNodeStoragePath() {
        String base = nodeDataPath;
        if (StrUtil.isBlank(base)) {
            base = System.getProperty("user.dir") + "/data";
        }
        return base + "/" + getCurrentNodeName().replace(':', '_').replace('.', '_');
    }

    enum Role {

        /**
         * keeper节点
         */
        keeper,
        /**
         * worker节点
         */
        worker

    }

}
