package com.jmqtt.core.cluster.handler;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.cluster.record.ClusterMessage;
import com.jmqtt.core.cluster.record.ClientDisconnectRecord;
import com.jmqtt.core.netty.session.ClientDisconnectUtil;
import lombok.extern.slf4j.Slf4j;

/**
 * 接收其他节点单播过来的「断开客户端」请求，在连接所属节点本地执行断开。
 */
@Slf4j
public class ClientDisconnectHandler implements ClusterMessageHandler<ClientDisconnectRecord> {

    @Override
    public ClusterMessage.EventType getType() {
        return ClusterMessage.EventType.CLIENT_DISCONNECT;
    }

    @Override
    public void handle(ClusterMessage<ClientDisconnectRecord> msg) {
        ClientDisconnectRecord record = msg.getPayload();
        if (record == null || StrUtil.isBlank(record.getClientId())) {
            return;
        }
        boolean ok = ClientDisconnectUtil.disconnectLocal(record.getClientId());
        if (!ok) {
            log.debug("[ClusterMsg] client not connected on this node, clientId={}", record.getClientId());
        }
    }

    public static ClientDisconnectHandler of() {
        return new ClientDisconnectHandler();
    }

}
