package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;

/**
 * 订阅树节点 VO（对应 core 的 TopicNodeSnapshot），供控制台树形视图按层懒加载。
 */
@Getter
@Setter
public class TopicTreeNodeVO {

    private String name;

    private String path;

    /** 直接挂在该节点上的订阅数 */
    private int directCount;

    /** 该节点及其所有后代节点的订阅数之和 */
    private int subscriberCount;

    private boolean hasChildren;

    /** 是否为 MQTT 通配符或共享订阅节点 */
    private boolean wildcard;

    /** 直接挂在该节点上的订阅列表 */
    private List<SubscriptionVO> subscriptions = new ArrayList<>();
}
