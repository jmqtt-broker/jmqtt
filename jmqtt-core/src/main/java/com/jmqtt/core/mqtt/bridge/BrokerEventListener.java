package com.jmqtt.core.mqtt.bridge;

/**
 * Broker 内部事件监听器，由 starter 模块主动注册。
 *
 * <p>core 只定义纯 Java 接口，零 Spring、零驱动依赖；后续扩展订阅/取消订阅/客户端上下线等监听
 * 只需在此追加 default 方法，不影响已有实现。
 */
public interface BrokerEventListener {

    default void onPublish(PublishEvent event) {
    }

    default void onSubscribe(SubscribeEvent event) {
    }

    default void onUnsubscribe(UnsubscribeEvent event) {
    }

    default void onClientConnect(ClientEvent event) {
    }

    default void onClientDisconnect(ClientEvent event) {
    }
}
