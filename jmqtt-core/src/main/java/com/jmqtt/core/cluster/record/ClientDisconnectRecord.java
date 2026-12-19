package com.jmqtt.core.cluster.record;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * 管理端断开客户端连接的跨节点消息负载。
 *
 * <p>与 {@link ClusterMessageRecord} 一样必须保持为普通 POJO（非 final 字段 + 无参构造），
 * 不能用 Java record，否则 Ignite BinaryMarshaller 反序列化会失败。
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class ClientDisconnectRecord {

    private String clientId;

    public static ClientDisconnectRecord of(String clientId) {
        return new ClientDisconnectRecord(clientId);
    }

}
