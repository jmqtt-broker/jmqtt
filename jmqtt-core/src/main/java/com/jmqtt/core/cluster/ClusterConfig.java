package com.jmqtt.core.cluster;

import cn.hutool.core.util.IdUtil;
import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.config.LocalConfig;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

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
            this.currentNodeName = "JMQTT-CLUSTER-NODE-" + getLocalAddress() + "_" + port;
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
