package com.jmqtt.boot.starter.bridge;

import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.core.mqtt.bridge.PublishEvent;

import java.util.List;

/** 统一桥接驱动接口：所有驱动实现由 starter 管理，core 零依赖 */
public interface BridgeDriver {

    void start(BridgeDefinition def, List<BridgeRule> rules, BridgeContext ctx);

    void stop();

    /** SINK 方向：处理一条来自 Broker 的发布事件 */
    void onPublish(PublishEvent event);

    /** 连通性测试：失败抛异常 */
    void test(BridgeDefinition def, List<BridgeRule> rules);

    /** 当前运行状态：CONNECTED / ERROR / STOPPED */
    String status();
}
