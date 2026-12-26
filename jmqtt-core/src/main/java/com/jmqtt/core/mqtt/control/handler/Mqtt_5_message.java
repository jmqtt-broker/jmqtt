package com.jmqtt.core.mqtt.control.handler;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.exception.BrokerException;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import com.jmqtt.core.mqtt.helper.ReceiveMaximumManager;
import com.jmqtt.core.mqtt.helper.TopicAliasManager;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.handler.codec.mqtt.*;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class Mqtt_5_message extends Mqtt_3_4_message {

    public Mqtt_5_message(JmqttAuth jmqttAuth, BrokerConfig brokerConfig, ClusterConfig clusterConfig,
                          SessionStore sessionStore, MessageStore messageStore,
                          SubscriptionMatcher subscriptionMatcher, MessageDispatcher messageDispatcher) {
        super(jmqttAuth, brokerConfig, clusterConfig, sessionStore, messageStore, subscriptionMatcher, messageDispatcher);
    }

    @Override
    public Message buildMessage(ClientSession clientSession, MqttPublishMessage publishMessage) {
        Message message = super.buildMessage(clientSession, publishMessage);
        String clientId = clientSession.getClientId();
        MqttPublishVariableHeader variableHeader = publishMessage.variableHeader();
        String topic = variableHeader.topicName();
        MqttProperties properties = variableHeader.properties();
        if (properties != null && !properties.isEmpty()) {
            MqttProperties.IntegerProperty topicAlias = (MqttProperties.IntegerProperty)
                    properties.getProperty(MqttProperties.TOPIC_ALIAS);
            if (topicAlias != null) {
                if (topicAlias.value() > brokerConfig.getTopicAliasMaximum()) {
                    throw BrokerException.of(Reason.TOPIC_ALIAS_INVALID);
                }
                if (StrUtil.isNotBlank(topic)) {
                    TopicAliasManager.put(clientId, topicAlias.value(), topic);
                } else {
                    String realTopic = TopicAliasManager.get(clientId, topicAlias.value());
                    if (StrUtil.isNotBlank(realTopic)) {
                        message.getHeaders().put(MessageHeader.TOPIC, realTopic);
                    } else {
                        // 没有根据别名找到topic，可能是重连后发送了带别名的消息，正确做法是重连后
                        // 重新建立主题 -> 别名的映射关系
                        throw BrokerException.of(Reason.PROTOCOL_ERROR);
                    }
                }
            }
            message.setProperties(MessageUtil.propertyMap(properties));
        }
        return message;
    }

    @Override
    protected void handleQos1(ClientSession clientSession, Message message) {
        if (ReceiveMaximumManager.acquireInbound(clientSession.getClientId())) {
            handleQos1Internal(clientSession, message);
        } else {
            MessageUtil.sendDisconnect(clientSession, Reason.RECEIVE_MAXIMUM_EXCEEDED);
        }
    }

    @Override
    protected void handleQos2(ClientSession clientSession, Message message) {
        String clientId = clientSession.getClientId();
        byte reasonCode = hasMatchedSubscribers(message)
                ? Reason.SUCCESS.getReasonCode()
                : Reason.NO_MATCHING_SUBSCRIBERS.getReasonCode();
        if (!sessionStore.existInboundMsg(clientId, message.getMsgId())) {
            if (ReceiveMaximumManager.acquireInbound(clientId)) {
                recordInbound(message, 2);
                sessionStore.cacheInboundMsg(message.getClientId(), message);
                MqttMessage pubRecMessage = MessageUtil.getPubReplyMessage(message.getMsgId(),
                        MqttMessageType.PUBREC, reasonCode, null, false);
                clientSession.getCtx().writeAndFlush(pubRecMessage);
            } else {
                MessageUtil.sendDisconnect(clientSession, Reason.RECEIVE_MAXIMUM_EXCEEDED);
            }
        } else {
            recordDupInbound(message);
            MqttMessage pubRecMessage = MessageUtil.getPubReplyMessage(message.getMsgId(),
                    MqttMessageType.PUBREC, reasonCode, null, true);
            clientSession.getCtx().writeAndFlush(pubRecMessage);
        }
    }
}
