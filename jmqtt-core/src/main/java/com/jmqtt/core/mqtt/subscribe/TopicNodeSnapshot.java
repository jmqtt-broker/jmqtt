package com.jmqtt.core.mqtt.subscribe;

import com.jmqtt.core.mqtt.model.Subscription;
import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;

/**
 * 订阅树节点的只读快照（管理端展示用）。
 * 与运行时 TreeNode 解耦，避免暴露内部 Token / Subscription 对象引用。
 */
@Getter
@Setter
public class TopicNodeSnapshot {

    private String name;

    private String path;

    /** 直接挂在该节点上的订阅数 */
    private int directCount;

    /** 该节点及其所有后代节点的订阅数之和 */
    private int subscriberCount;

    private boolean hasChildren;

    /** 是否为 MQTT 通配符或共享订阅节点 */
    private boolean wildcard;

    /** 直接挂在该节点上的订阅快照 */
    private List<Subscription> subscriptions = new ArrayList<>();
}
