package com.jmqtt.core.netty.session;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.cluster.record.ClusterMessage;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.cluster.record.ClientDisconnectRecord;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import io.netty.channel.ChannelHandlerContext;
import lombok.extern.slf4j.Slf4j;

/**
 * 管理端断开客户端连接：客户端连接可能挂在集群任意节点上，需先按会话记录的 brokerId 定位节点，
 * 再在该节点本地发送 MQTT 5 DISCONNECT(0x98 Administrative action) 并关闭连接（MQTT 3.x 直接关闭连接）。
 */
@Slf4j
public final class ClientDisconnectUtil {

    private ClientDisconnectUtil() {
    }

    /**
     * 请求断开指定客户端当前连接。
     *
     * @param clientId 客户端ID
     * @param brokerId 会话记录中客户端连接所属节点
     * @return true 表示断开请求已受理（本地已下发 / 已单播至目标节点）；false 表示本节点未找到该客户端连接
     */
    public static boolean disconnect(String clientId, String brokerId) {
        if (StrUtil.isBlank(clientId)) {
            return false;
        }
        if (StrUtil.isBlank(brokerId) || brokerId.equals(JmqttContext.currentNodeName())) {
            return disconnectLocal(clientId);
        }
        boolean sent = JmqttCluster.unicast(brokerId, ClusterMessage.of(
                ClusterMessage.EventType.CLIENT_DISCONNECT, ClientDisconnectRecord.of(clientId)));
        if (sent) {
            log.info("[ClientDisconnect] unicast disconnect request, clientId={}, targetBrokerId={}", clientId, brokerId);
        }
        return sent;
    }

    /**
     * 仅在本节点执行断开：找到本地维护的 ClientSession 后发送 DISCONNECT 并关闭 channel。
     * channel 关闭后会走正常的下线流程（会话置离线/过期、发布遗嘱、清理本地会话缓存）。
     *
     * @return true 已下发断开；false 本节点不存在该客户端的活动连接
     */
    public static boolean disconnectLocal(String clientId) {
        if (StrUtil.isBlank(clientId)) {
            return false;
        }
        ClientSession session = ClientManager.getClient(clientId);
        if (session == null) {
            log.warn("[ClientDisconnect] client session not found on local node, clientId={}, brokerId={}",
                    clientId, JmqttContext.currentNodeName());
            return false;
        }
        ChannelHandlerContext ctx = session.getCtx();
        if (ctx == null || !ctx.channel().isActive()) {
            log.warn("[ClientDisconnect] channel inactive on local node, clientId={}, brokerId={}",
                    clientId, JmqttContext.currentNodeName());
            return false;
        }
        log.info("[ClientDisconnect] administrative disconnect, clientId={}, brokerId={}",
                clientId, JmqttContext.currentNodeName());
        MessageUtil.sendDisconnect(session, Reason.ADMINISTRATIVE_ACTION);
        return true;
    }

}
