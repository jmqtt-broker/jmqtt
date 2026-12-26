package com.jmqtt.boot.starter.bridge.model;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 桥接器定义（Ignite 持久化 POJO，禁止使用 Java record）。
 *
 * <p>ownerBrokerId 由服务内部按集群拓扑决策，页面不暴露节点选择。
 */
@Getter
@Setter
public class BridgeDefinition implements Serializable {

    private static final long serialVersionUID = 1L;

    private String id;
    private String name;
    /** kafka / postgresql / rabbitmq / mqtt / rocketmq / mysql / redis / websocket */
    private String type;
    private boolean enabled;
    private Map<String, String> config = new HashMap<>();
    /** 服务内部决策的执行节点（不暴露给用户编辑） */
    private String ownerBrokerId;
    private long createdAt;
    private long updatedAt;
}
