package com.jmqtt.core.mqtt.model;

public class MessageHeader {

    public static final String TOPIC = "topic";

    public static final String QOS = "qos";

    public static final String RETAIN = "retain";

    public static final String WILL = "will";

    public static final String DUP = "dup";

    public static final String REMAINING_LENGTH = "remainingLength";

    /**
     * 发布时预匹配得到的有效订阅者集合（Set&lt;Subscription&gt;）。
     * 仅在本节点派发流程内临时流转，用于 ACK 反馈与派发复用；
     * 进入任何本地缓存或跨节点序列化之前必须摘除（见 MessageDispatcher.handleRoute）。
     */
    public static final String MATCHED_SUBSCRIPTIONS = "matchedSubscriptions";

    /** 消息来源桥接器 ID（null 表示来自 MQTT 客户端；非 null 用于 Sink 防环过滤） */
    public static final String BRIDGE_ORIGIN = "bridgeOrigin";

}
