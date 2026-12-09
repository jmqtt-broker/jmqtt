package com.jmqtt.core.cluster;

import cn.hutool.core.util.IdUtil;
import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.config.LocalConfig;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;

@Getter
@Setter
@NoArgsConstructor
@LocalConfig
public class ClusterConfig {

    private String clusterName = "JMQTT-CLUSTER";

    private String currentNodeName;

    private Role role = Role.worker;

    private Integer port = 5701;

    private List<String> seedNodes = List.of("127.0.0.1:5701");

    private String nodeDataPath = "/opt/node/data";

    public String getCurrentNodeName() {
        if (StrUtil.isBlank(currentNodeName)) {
            try {
                this.currentNodeName = "JMQTT-CLUSTER-NODE-" + InetAddress.getLocalHost().getHostAddress() + ":" + port;
            } catch (UnknownHostException e) {
                this.currentNodeName = "JMQTT-CLUSTER-NODE-UNKNOWN" + IdUtil.getSnowflakeNextIdStr();
            }
        }
        return currentNodeName;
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
