package com.jmqtt.core.cluster.record;

import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.Subscription;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * 跨节点消息转发的负载容器。
 *
 * <p>务必保持为「非 final 字段 + 无参构造」的普通 POJO，不要改回 Java record。
 * Ignite 2.x 的 BinaryMarshaller 反序列化 POJO 时通过反射 {@code Field.set} 写字段，
 * record 的字段是 {@code private final}，会抛
 * {@code IllegalAccessException: Can not set final ... field}，
 * 导致消息在到达 messaging listener 之前就被 Ignite 静默丢弃
 * （表现为发送侧 sent OK、接收侧零日志）。
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class ClusterMessageRecord {

    private Message message;

    private Subscription subscription;

    private Boolean retain;

    /** 保留 record 风格的访问器，兼容既有调用（如 PublishMessageHandler）。 */
    public Message message() {
        return message;
    }

    /** 保留 record 风格的访问器，兼容既有调用。 */
    public Subscription subscription() {
        return subscription;
    }

    /** 保留 record 风格的访问器，兼容既有调用。 */
    public Boolean retain() {
        return retain;
    }

    public static ClusterMessageRecord of(Message message, Subscription subscription, Boolean retain) {
        return new ClusterMessageRecord(message, subscription, retain);
    }

}
