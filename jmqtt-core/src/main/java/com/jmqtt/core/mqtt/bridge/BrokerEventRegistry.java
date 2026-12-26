package com.jmqtt.core.mqtt.bridge;

/** 事件注册表：starter 主动注册监听器，core 在协议链路中触发事件 */
public interface BrokerEventRegistry {

    void register(BrokerEventListener listener);

    void unregister(BrokerEventListener listener);

    void firePublish(PublishEvent event);

    void fireSubscribe(SubscribeEvent event);

    void fireUnsubscribe(UnsubscribeEvent event);

    void fireClientConnect(ClientEvent event);

    void fireClientDisconnect(ClientEvent event);
}
