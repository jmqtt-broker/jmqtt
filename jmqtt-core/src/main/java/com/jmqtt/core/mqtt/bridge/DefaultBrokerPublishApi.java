package com.jmqtt.core.mqtt.bridge;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.metrics.MessageMetricsCollector;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.store.MessageStore;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Source 桥接器反向注入实现。
 *
 * <p>与 MQTT 客户端 PUBLISH 共用同一条下游链路：发布 ACL → retain → 消息统计 →
 * MessageDispatcher（订阅树匹配 + 集群单播）→ 触发 publish 事件（带 originBridgeId 以防 Sink 回环）。
 */
@Slf4j
public final class DefaultBrokerPublishApi implements BrokerPublishApi {

    private final BrokerEventRegistry eventRegistry;

    public DefaultBrokerPublishApi(BrokerEventRegistry eventRegistry) {
        this.eventRegistry = eventRegistry;
    }

    @Override
    public boolean publishFromBridge(BridgePublishRequest request) {
        if (request == null || StrUtil.isBlank(request.getTopic())) {
            log.warn("[BridgePublish] reject: topic is blank");
            return false;
        }
        int qos = request.getQos();
        if (qos < 0 || qos > 2) {
            log.warn("[BridgePublish] reject: invalid qos={}, topic={}", qos, request.getTopic());
            return false;
        }
        byte[] payload = request.getPayload() == null ? new byte[0] : request.getPayload();
        String originBridgeId = request.getOriginBridgeId();
        String clientId = StrUtil.isNotBlank(request.getClientId())
                ? request.getClientId() : "bridge:" + originBridgeId;
        String username = request.getUsername();
        String topic = request.getTopic();

        // 1. 发布 ACL（与客户端发布完全同一口径，支持 ${clientId} / ${username} 占位符）
        if (!JmqttContext.getJmqttAuth().publishVerify(clientId, username, topic)) {
            log.warn("[BridgePublish] denied by ACL, clientId={}, username={}, topic={}", clientId, username, topic);
            return false;
        }
        if (request.isRetain() && JmqttContext.getJmqttConfig() != null
                && !JmqttContext.getJmqttConfig().getBroker().getRetainAvailable()) {
            log.warn("[BridgePublish] reject: retain not available, topic={}", topic);
            return false;
        }

        // 2. 构造统一 Message
        Message message = new Message();
        long now = System.currentTimeMillis();
        message.setStoreTime(now);
        message.setMsgId(0);
        message.setClientId(clientId);
        message.setPayload(payload);
        Map<String, Object> headers = new HashMap<>();
        headers.put(MessageHeader.TOPIC, topic);
        headers.put(MessageHeader.QOS, qos);
        headers.put(MessageHeader.RETAIN, request.isRetain());
        headers.put(MessageHeader.DUP, false);
        int remainingLength = computeRemainingLength(topic, payload, qos);
        headers.put(MessageHeader.REMAINING_LENGTH, remainingLength);
        if (StrUtil.isNotBlank(originBridgeId)) {
            headers.put(MessageHeader.BRIDGE_ORIGIN, originBridgeId);
        }
        message.setHeaders(headers);
        message.setProperties(request.getMqtt5Properties() == null
                ? new HashMap<>() : new HashMap<>(request.getMqtt5Properties()));

        // 3. 上行消息与流量统计（clientId = bridge:{bridgeId}，节点/集群累计同步增加）
        MessageMetricsCollector.getInstance().recordInbound(
                clientId, qos, MessageUtil.getTotalPacketSize(remainingLength));

        // 4. retain 写入（先摘除临时 header，避免污染持久化数据）
        Object matched = message.removeHeader(MessageHeader.MATCHED_SUBSCRIPTIONS);
        MessageStore messageStore = JmqttContext.getMessageStore();
        if (messageStore != null) {
            messageStore.retainHandle(message);
        }
        if (matched != null) {
            message.putHeader(MessageHeader.MATCHED_SUBSCRIPTIONS, matched);
        }

        // 5. 触发发布事件（Sink 侧按 originBridgeId 跳过，防止桥接回环）
        if (eventRegistry != null) {
            eventRegistry.firePublish(new PublishEvent(topic, qos, request.isRetain(), payload,
                    clientId, username, now, 0, message.getProperties(), originBridgeId));
        }

        // 6. 交付 MessageDispatcher，由现有订阅树/集群单播完成分发
        JmqttContext.getMessageDispatcher().accept(message);
        return true;
    }

    private static int computeRemainingLength(String topic, byte[] payload, int qos) {
        // 2(topicLen) + topicBytes + (qos>0 ? 2(packetId) : 0) + payload
        return 2 + topic.getBytes(StandardCharsets.UTF_8).length + (qos > 0 ? 2 : 0) + payload.length;
    }
}
