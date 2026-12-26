package com.jmqtt.core.mqtt.bridge;

/** Source 桥接器向 Broker 集群注入消息的入口 */
public interface BrokerPublishApi {

    /**
     * 以 bridge:{bridgeId} 身份发布消息：经过发布 ACL、写入 retain、计入消息统计，
     * 再复用现有订阅树/集群单播分发到全集群。
     *
     * @return true 表示校验通过并已提交分发，false 表示 ACL 拒绝或参数非法
     */
    boolean publishFromBridge(BridgePublishRequest request);
}
