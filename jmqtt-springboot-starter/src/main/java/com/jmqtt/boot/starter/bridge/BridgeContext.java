package com.jmqtt.boot.starter.bridge;

import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;

/** 驱动运行上下文：向 Broker 注入 Source 消息、回写运行指标与状态 */
public interface BridgeContext {

    /**
     * Source 驱动将外部消息注入 Broker 集群。
     * 内部执行发布 ACL、retain、消息统计，并以 bridge:{bridgeId} 身份分发。
     */
    boolean publishToBroker(BridgeDefinition def, BridgeRule rule, String topic,
                            int qos, boolean retain, byte[] payload);

    void onSuccess();

    void onFailure(String error);

    void onRetry();

    void onDrop();

    void onStatus(String status, String lastError);
}
