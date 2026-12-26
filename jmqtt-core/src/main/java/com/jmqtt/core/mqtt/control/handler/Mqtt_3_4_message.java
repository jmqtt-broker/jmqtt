package com.jmqtt.core.mqtt.control.handler;

import com.jmqtt.core.cluster.ClusterAclStore;
import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.exception.AclDeniedException;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.bridge.BrokerEventRegistry;
import com.jmqtt.core.mqtt.bridge.PublishEvent;
import com.jmqtt.core.exception.BrokerException;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import com.jmqtt.core.mqtt.helper.ReceiveMaximumManager;
import com.jmqtt.core.mqtt.metrics.MessageMetricsCollector;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.handler.codec.mqtt.*;
import lombok.extern.slf4j.Slf4j;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

@Slf4j
public class Mqtt_3_4_message implements MessageHandler {

    protected final JmqttAuth jmqttAuth;

    protected final BrokerConfig brokerConfig;

    protected final ClusterConfig clusterConfig;

    protected final SessionStore sessionStore;

    protected final MessageStore messageStore;

    protected final SubscriptionMatcher subscriptionMatcher;

    protected final MessageDispatcher messageDispatcher;

    public Mqtt_3_4_message(JmqttAuth jmqttAuth, BrokerConfig brokerConfig, ClusterConfig clusterConfig,
                            SessionStore sessionStore, MessageStore messageStore,
                            SubscriptionMatcher subscriptionMatcher, MessageDispatcher messageDispatcher) {
        this.jmqttAuth = jmqttAuth;
        this.brokerConfig = brokerConfig;
        this.clusterConfig = clusterConfig;
        this.sessionStore = sessionStore;
        this.messageStore = messageStore;
        this.subscriptionMatcher = subscriptionMatcher;
        this.messageDispatcher = messageDispatcher;
    }

    @Override
    public Message buildMessage(ClientSession clientSession, MqttPublishMessage publishMessage) {
        String clientId = clientSession.getClientId();
        MqttFixedHeader fixedHeader = publishMessage.fixedHeader();
        MqttPublishVariableHeader variableHeader = publishMessage.variableHeader();
        MqttQoS qos = fixedHeader.qosLevel();
        if (qos.value() > brokerConfig.getMaximumQos()) {
            throw BrokerException.of(Reason.QOS_NOT_SUPPORTED);
        }
        String topic = variableHeader.topicName();
        Message msg = new Message();
        msg.setStoreTime(System.currentTimeMillis());
        msg.setMsgId(variableHeader.packetId());
        msg.setPayload(MessageUtil.readBytesFromByteBuf(publishMessage.payload()));
        msg.setClientId(clientId);
        Map<String, Object> headers = new HashMap<>();
        headers.put(MessageHeader.TOPIC, topic);
        headers.put(MessageHeader.QOS, qos.value());
        headers.put(MessageHeader.RETAIN, fixedHeader.isRetain());
        headers.put(MessageHeader.DUP, fixedHeader.isDup());
        headers.put(MessageHeader.REMAINING_LENGTH, fixedHeader.remainingLength());
        msg.setHeaders(headers);
        return msg;
    }

    @Override
    public MessageHandler checkMessage(ClientSession clientSession, MqttFixedHeader fixedHeader, Message message) {
        String clientId = clientSession.getClientId();
        String username = clientSession.getUsername();
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        // 延迟主题按延迟到期后的真实 topic 判定 ACL，防止绕过对真实主题的发布限制
        String aclTopic = topic;
        if (brokerConfig.isEnableDelayPub() && TimerUtil.isDelayTopic(topic)) {
            String realTopic = TimerUtil.extractRealTopic(topic);
            if (realTopic != null && !realTopic.isEmpty()) {
                aclTopic = realTopic;
            }
        }
        if (!jmqttAuth.publishVerify(clientId, username, aclTopic)) {
            log.warn("PUBLISH denied by ACL, clientId={}, username={}, topic={}", clientId, username, aclTopic);
            if (clientSession.isMqtt5() && fixedHeader.qosLevel().value() > 0) {
                MqttMessageType replyType = fixedHeader.qosLevel() == MqttQoS.AT_LEAST_ONCE
                        ? MqttMessageType.PUBACK : MqttMessageType.PUBREC;
                clientSession.getCtx().writeAndFlush(MessageUtil.getPubReplyMessage(
                        message.getMsgId(), replyType, Reason.NOT_AUTHORIZED.getReasonCode(), null, false));
                throw AclDeniedException.of(true);
            }
            throw AclDeniedException.of(false);
        }
        if (!brokerConfig.getRetainAvailable() && fixedHeader.isRetain()) {
            // broker没有开启保留消息功能，禁止发布保留消息
            log.warn("retain not available, clientId: {}", clientId);
            throw BrokerException.of(Reason.RETAIN_NOT_SUPPORTED);
        } else if (MessageUtil.getTotalPacketSize(fixedHeader.remainingLength()) > brokerConfig.getMaximumPacketSize()) {
            log.warn("exceeding packet size, clientId: {}, packetSize: {}, maxSize: {}", clientId,
                    MessageUtil.getTotalPacketSize(fixedHeader.remainingLength()), brokerConfig.getMaximumPacketSize());
            throw BrokerException.of(Reason.PACKET_TOO_LARGE);
        }
        return this;
    }

    @Override
    public void handleMessage(ClientSession clientSession, Message message, MqttQoS qos) {
        preMatchSubscriptions(message);
        switch (qos) {
            case MqttQoS.AT_MOST_ONCE:
                recordInbound(message, 0);
                dispatcherMessage(message);
                break;
            case MqttQoS.AT_LEAST_ONCE:
                handleQos1(clientSession, message);
                break;
            case MqttQoS.EXACTLY_ONCE:
                handleQos2(clientSession, message);
                break;
            default:
                log.warn("publish wrong message, clientId = {}, qos = {}", message.getClientId(), qos);
        }
    }

    /** 上行计数：仅统计通过校验后的正常 PUBLISH，QoS 2 重发走 recordDupInbound，不进主速率。 */
    protected void recordInbound(Message message, int qos) {
        Number remainingLength = (Number) message.getHeader(MessageHeader.REMAINING_LENGTH);
        long bytes = remainingLength == null ? 0
                : MessageUtil.getTotalPacketSize(remainingLength.intValue());
        MessageMetricsCollector.getInstance().recordInbound(message.getClientId(), qos, bytes);
    }

    protected void recordDupInbound(Message message) {
        Number remainingLength = (Number) message.getHeader(MessageHeader.REMAINING_LENGTH);
        long bytes = remainingLength == null ? 0
                : MessageUtil.getTotalPacketSize(remainingLength.intValue());
        MessageMetricsCollector.getInstance().recordDupInbound(message.getClientId(), bytes);
    }

    /**
     * 发布时预匹配订阅者，结果暂存到消息 header，供 ACK 反馈与后续派发复用，避免二次匹配。
     * 延迟主题的实际派发发生在延迟到期之后，届时订阅关系可能已变化，故跳过预匹配。
     */
    protected void preMatchSubscriptions(Message message) {
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        if (brokerConfig.isEnableDelayPub() && TimerUtil.isDelayTopic(topic)) {
            return;
        }
        Set<Subscription> subscriptions = subscriptionMatcher.match(topic, message.getClientId());
        subscriptionMatcher.filterEffectiveSubscriptions(subscriptions, message.getClientId());
        message.putHeader(MessageHeader.MATCHED_SUBSCRIPTIONS, subscriptions);
    }

    /**
     * 是否有有效订阅者。header 不存在（延迟主题/重发等未预匹配场景）时按有订阅者处理，不改 ACK。
     */
    protected boolean hasMatchedSubscribers(Message message) {
        Object value = message.getHeader(MessageHeader.MATCHED_SUBSCRIPTIONS);
        return !(value instanceof Set<?> set) || !set.isEmpty();
    }

    protected void handleQos1(ClientSession clientSession, Message message) {
        handleQos1Internal(clientSession, message);
    }

    protected void handleQos1Internal(ClientSession clientSession, Message message) {
        recordInbound(message, 1);
        byte reasonCode = hasMatchedSubscribers(message)
                ? Reason.SUCCESS.getReasonCode()
                : Reason.NO_MATCHING_SUBSCRIBERS.getReasonCode();
        MqttMessage pubAckMessage = MessageUtil.getPubReplyMessage(message.getMsgId(),
                MqttMessageType.PUBACK, reasonCode, null, false);
        clientSession.getCtx().writeAndFlush(pubAckMessage);
        dispatcherMessage(message);
        ReceiveMaximumManager.releaseInbound(clientSession.getClientId());
    }

    protected void handleQos2(ClientSession clientSession, Message message) {
        String clientId = clientSession.getClientId();
        byte reasonCode = hasMatchedSubscribers(message)
                ? Reason.SUCCESS.getReasonCode()
                : Reason.NO_MATCHING_SUBSCRIBERS.getReasonCode();
        if (!sessionStore.existInboundMsg(clientId, message.getMsgId())) {
            recordInbound(message, 2);
            sessionStore.cacheInboundMsg(message.getClientId(), message);
            MqttMessage pubRecMessage = MessageUtil.getPubReplyMessage(message.getMsgId(),
                    MqttMessageType.PUBREC, reasonCode, null, false);
            clientSession.getCtx().writeAndFlush(pubRecMessage);
        } else {
            // 客户端重发的消息，直接返回pubRec, 不释放配额
            recordDupInbound(message);
            log.warn("publish message {} exist, clientId: {}.", message.getMsgId(), clientId);
            MqttMessage pubRecMessage = MessageUtil.getPubReplyMessage(message.getMsgId(),
                    MqttMessageType.PUBREC, reasonCode, null, true);
            clientSession.getCtx().writeAndFlush(pubRecMessage);
        }
    }

    @Override
    public void dispatcherMessage(Message message) {
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        if (brokerConfig.isEnableDelayPub() && TimerUtil.isDelayTopic(topic)) {
            TimerUtil.createDelayPubTask(message);
        } else {
            // retain 消息会写入 Ignite 缓存，先摘除仅用于本次派发的临时订阅集合，避免污染持久化数据；
            // 存完放回，供入队后 handleRoute 复用。
            Object matchedSubscriptions = message.removeHeader(MessageHeader.MATCHED_SUBSCRIPTIONS);
            messageStore.retainHandle(message);
            if (matchedSubscriptions != null) {
                message.putHeader(MessageHeader.MATCHED_SUBSCRIPTIONS, matchedSubscriptions);
            }
            // Sink 触发点：ACL 通过、QoS2 去重之后、进入 MessageDispatcher 之前，每个发布仅触发一次
            fireBridgePublish(message);
            messageDispatcher.accept(message);
        }
    }

    /** 向 starter 注册的监听器广播发布事件；无监听器时零开销返回 */
    protected void fireBridgePublish(Message message) {
        BrokerEventRegistry registry = JmqttContext.getEventRegistry();
        if (registry == null) {
            return;
        }
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        Object qosValue = message.getHeader(MessageHeader.QOS);
        int qos = qosValue instanceof Number n ? n.intValue() : 0;
        boolean retain = Boolean.TRUE.equals(message.getHeader(MessageHeader.RETAIN));
        String clientId = message.getClientId();
        ClientSession session = ClientManager.getClient(clientId);
        String username = session != null ? session.getUsername() : ClusterAclStore.resolveUsername(clientId);
        String originBridgeId = (String) message.getHeader(MessageHeader.BRIDGE_ORIGIN);
        registry.firePublish(new PublishEvent(topic, qos, retain, message.getPayload(),
                clientId, username, message.getStoreTime(), message.getMsgId(),
                message.getProperties(), originBridgeId));
    }

}
