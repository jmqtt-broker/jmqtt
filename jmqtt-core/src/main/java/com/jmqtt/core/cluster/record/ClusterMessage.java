package com.jmqtt.core.cluster.record;

import com.jmqtt.core.mqtt.JmqttContext;
import lombok.*;

import java.io.Serializable;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ClusterMessage<T> implements Serializable {

    private EventType eventType;

    private String brokerId;

    private T payload;

    public enum EventType {

        MESSAGE_DISPATCH,

        /** 管理端断开客户端连接（由连接所属节点执行本地断开） */
        CLIENT_DISCONNECT,

    }

    public static <T> ClusterMessage<T> of(EventType type, String brokerId, T payload) {
        return ClusterMessage.<T>builder()
                .eventType(type)
                .brokerId(brokerId)
                .payload(payload)
                .build();
    }

    public static <T> ClusterMessage<T> of(EventType type, T payload) {
        return ClusterMessage.of(type, JmqttContext.currentNodeName(), payload);
    }

}
