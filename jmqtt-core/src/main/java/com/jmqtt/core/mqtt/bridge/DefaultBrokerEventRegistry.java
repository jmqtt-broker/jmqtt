package com.jmqtt.core.mqtt.bridge;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** 监听器分发实现：单监听器异常隔离，不影响消息收发主链路与其他监听器 */
@Slf4j
public final class DefaultBrokerEventRegistry implements BrokerEventRegistry {

    private final CopyOnWriteArrayList<BrokerEventListener> listeners = new CopyOnWriteArrayList<>();

    @Override
    public void register(BrokerEventListener listener) {
        if (listener != null) {
            listeners.addIfAbsent(listener);
        }
    }

    @Override
    public void unregister(BrokerEventListener listener) {
        if (listener != null) {
            listeners.remove(listener);
        }
    }

    @Override
    public void firePublish(PublishEvent event) {
        if (listeners.isEmpty()) {
            return;
        }
        for (BrokerEventListener l : listeners) {
            try {
                l.onPublish(event);
            } catch (Exception e) {
                log.warn("[BrokerEvent] onPublish listener failed: {}", l.getClass().getName(), e);
            }
        }
    }

    @Override
    public void fireSubscribe(SubscribeEvent event) {
        for (BrokerEventListener l : listeners) {
            try {
                l.onSubscribe(event);
            } catch (Exception e) {
                log.warn("[BrokerEvent] onSubscribe listener failed", e);
            }
        }
    }

    @Override
    public void fireUnsubscribe(UnsubscribeEvent event) {
        for (BrokerEventListener l : listeners) {
            try {
                l.onUnsubscribe(event);
            } catch (Exception e) {
                log.warn("[BrokerEvent] onUnsubscribe listener failed", e);
            }
        }
    }

    @Override
    public void fireClientConnect(ClientEvent event) {
        for (BrokerEventListener l : listeners) {
            try {
                l.onClientConnect(event);
            } catch (Exception e) {
                log.warn("[BrokerEvent] onClientConnect listener failed", e);
            }
        }
    }

    @Override
    public void fireClientDisconnect(ClientEvent event) {
        for (BrokerEventListener l : listeners) {
            try {
                l.onClientDisconnect(event);
            } catch (Exception e) {
                log.warn("[BrokerEvent] onClientDisconnect listener failed", e);
            }
        }
    }
}
