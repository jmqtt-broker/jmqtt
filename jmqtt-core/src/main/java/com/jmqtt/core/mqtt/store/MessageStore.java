
package com.jmqtt.core.mqtt.store;

import com.jmqtt.core.cluster.ClusterMessage;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.cluster.record.RetainMessageRecord;
import com.jmqtt.core.mqtt.control.dispatcher.RetainDispatcher;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;

import java.util.ArrayList;
import java.util.Collection;

/**
 * 设备消息处理：
 * will消息（遗嘱消息）
 * retain消息（保留消息）
 */
public interface MessageStore {

    /**
     * 存储clientId的遗嘱消息
     *
     * @param message  message
     * @return return
     */
    default boolean storeWillMessage(Message message) {
        return false;
    }

    /**
     * 清理该clientId的遗嘱消息
     *
     * @param clientId clientId
     * @return return
     */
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
                RetainDispatcher.acceptClearRetain((String) willMessage.getHeader(MessageHeader.TOPIC));
            }
        }
    }

    /**
     * 获取will消息
     *
     * @param clientId clientId
     * @return return
     */
    default Message getWillMessage(String clientId) {
        return null;
    }

    /**
     * 存储retain消息
     *
     * @param topic   topic
     * @param message message
     * @return return
     */
    default boolean storeRetainMessage(String topic, Message message) {
        return false;
    }

    /**
     * 清理该topic的 retain消息
     *
     * @param topic topic
     * @return return
     */
    default boolean clearRetainMessage(String topic) {
        return false;
    }

    default void storeRetainMessageLocalOnlyAsync(String topic, Message message) {
        storeRetainMessage(topic, message);
    }

    default void clearRetainMessageLocalOnlyAsync(String topic) {
        clearRetainMessage(topic);
    }

    /**
     * 获取所有retain消息
     *
     * @return return
     */
    default Collection<Message> getAllRetainMsg() {
        return new ArrayList<>();
    }

    /**
     * 根据订阅topic查询符合订阅的保留消息
     *
     * @return return
     */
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
            if (!RetainDispatcher.acceptClearRetain(topic)) {
                clearRetainMessageLocalOnlyAsync(topic);
                JmqttCluster.broadcast(ClusterMessage.of(ClusterMessage.EventType.RETAIN, RetainMessageRecord.of(topic, null)));
            }
        } else {
            if (!RetainDispatcher.acceptStoreRetain(topic, message)) {
                storeRetainMessageLocalOnlyAsync(topic, message);
                JmqttCluster.broadcast(ClusterMessage.of(ClusterMessage.EventType.RETAIN, RetainMessageRecord.of(topic, message)));
            }
        }
    }

}
