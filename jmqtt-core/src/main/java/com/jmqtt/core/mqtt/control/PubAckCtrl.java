package com.jmqtt.core.mqtt.control;

import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.ReceiveMaximumManager;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.helper.ChannelUtil;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.MqttMessage;
import lombok.extern.slf4j.Slf4j;

/**
 * 出栈消息接收到的客户端 pubAck报文：释放缓存的出栈消息
 */
@Slf4j
public class PubAckCtrl extends BaseCtrl {

    public PubAckCtrl(JmqttAuth jmqttAuth, BrokerConfig brokerConfig, ClusterConfig clusterConfig,
                    SessionStore sessionStore, MessageStore messageStore,
                    SubscriptionMatcher subscriptionMatcher, MessageDispatcher messageDispatcher) {
        super(jmqttAuth, brokerConfig, clusterConfig, sessionStore, messageStore, subscriptionMatcher, messageDispatcher);
    }

    @Override
    public void processCtrl(ChannelHandlerContext ctx, MqttMessage mqttMessage) {
        String clientId = ChannelUtil.getClientId(ctx.channel());
        int messageId = MessageUtil.getMessageId(mqttMessage);
        Message message = sessionStore.releaseOutboundMsg(clientId, messageId);
        if (message != null) {
            log.debug("[PubAck] -> Recieve PubAck message,clientId={},msgId={}", clientId, messageId);
            ReceiveMaximumManager.releaseOutbound(clientId);
        } else {
            log.debug("[PubAck] -> Outbound message not found (may be duplicate ack),clientId={},msgId={}", clientId, messageId);
        }
    }
}
