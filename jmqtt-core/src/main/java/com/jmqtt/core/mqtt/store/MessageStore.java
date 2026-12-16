package com.jmqtt.core.mqtt.store;

import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;

import java.util.ArrayList;
import java.util.Collection;

public interface MessageStore {

    default boolean storeWillMessage(Message message) {
        return false;
    }

    default boolean clearWillMessage(String clientId) {
        return false;
    }

    default void storeWillMessageLocalOnlyAsync(Message message) {
        storeWillMessage(message);
    }

    default void clearWillMessageLocalOnlyAsync(String clientId) {
        clearWillMessage(clientId);
    }

    default void clearWillAndWillRetain(String clientId) {
        Message willMessage = getWillMessage(clientId);
        if (willMessage != null) {
            clearWillMessageLocalOnlyAsync(clientId);
            Boolean retain = (Boolean) willMessage.getHeader(MessageHeader.RETAIN);
            if (retain != null && retain) {
                String topic = (String) willMessage.getHeader(MessageHeader.TOPIC);
                if (topic != null) {
                    clearRetainMessage(topic);
                }
            }
        }
    }

    default Message getWillMessage(String clientId) {
        return null;
    }

    default boolean storeRetainMessage(String topic, Message message) {
        return false;
    }

    default boolean clearRetainMessage(String topic) {
        return false;
    }

    default void storeRetainMessageLocalOnlyAsync(String topic, Message message) {
        storeRetainMessage(topic, message);
    }

    default void clearRetainMessageLocalOnlyAsync(String topic) {
        clearRetainMessage(topic);
    }

    default Collection<Message> getAllRetainMsg() {
        return new ArrayList<>();
    }

    default Collection<Message> getRetainMsg(String topic) {
        return new ArrayList<>();
    }

    default void retainHandle(Message message) {
        boolean retain = (boolean) message.getHeader(MessageHeader.RETAIN);
        if (!retain) {
            return;
        }
        int qos = (int) message.getHeader(MessageHeader.QOS);
        byte[] payload = message.getPayload();
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        if (qos == 0 || payload == null || payload.length == 0) {
            clearRetainMessage(topic);
        } else {
            storeRetainMessage(topic, message);
        }
    }
}
