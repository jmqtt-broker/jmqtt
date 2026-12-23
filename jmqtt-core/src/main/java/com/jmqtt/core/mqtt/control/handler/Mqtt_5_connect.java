package com.jmqtt.core.mqtt.control.handler;

import cn.hutool.core.util.IdUtil;
import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.exception.ConnectException;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.control.dispatcher.ReSendDispatcher;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.ReceiveMaximumManager;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.mqtt.timer.TimerType;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import com.jmqtt.core.netty.helper.ChannelUtil;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.*;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class Mqtt_5_connect extends Mqtt_3_4_connect {

    public Mqtt_5_connect(JmqttAuth jmqttAuth, BrokerConfig brokerConfig, ClusterConfig clusterConfig, SessionStore sessionStore,
                          MessageStore messageStore, SubscriptionMatcher subscriptionMatcher, ReSendDispatcher reSendMessageService) {
        super(jmqttAuth, brokerConfig, clusterConfig, sessionStore, messageStore, subscriptionMatcher, reSendMessageService);
    }

    @Override
    protected MqttConnectReturnCode bannedReturnCode() {
        return MqttConnectReturnCode.CONNECTION_REFUSED_BANNED;
    }

    public ConnectHandler clientIdVerify(String clientId) {
        if (!this.jmqttAuth.clientIdVerify(clientId)) {
            throw ConnectException.of(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, "authentication failed! clientId not allowed.");
        }
        return this;
    }

    public void verifySuccess(ChannelHandlerContext ctx, String clientId, boolean cleanStart,
                              String remoteAddress, MqttConnectMessage connectMessage) {
        MqttConnectVariableHeader variableHeader = connectMessage.variableHeader();
        int version = variableHeader.version();
        ChannelUtil.setClientId(ctx.channel(), clientId);
        ChannelUtil.setVersion(ctx.channel(), version);
        if (ChannelUtil.getUsername(ctx.channel()) == null && connectMessage.payload() != null) {
            ChannelUtil.setUsername(ctx.channel(), connectMessage.payload().userName());
        }
        String username = ChannelUtil.getUsername(ctx.channel());
        MqttProperties responseProperties = new MqttProperties();
        MqttProperties authProps = ctx.channel().attr(ChannelUtil.CONNACK_AUTH_PROPS_KEY).get();
        if (authProps != null) {
            for (MqttProperties.MqttProperty<?> p : authProps.listAll()) {
                responseProperties.add(p);
            }
        }
        if (clientId.isEmpty()) {
            clientId = brokerConfig.getClientIdPrefix() + IdUtil.getSnowflakeNextIdStr();
            responseProperties.add(new MqttProperties.StringProperty(MqttProperties.ASSIGNED_CLIENT_IDENTIFIER, clientId));
        }
        int heartbeatSec = variableHeader.keepAliveTimeSeconds();
        if (brokerConfig.isUseServerKeepalive() || (heartbeatSec <= 0 || heartbeatSec > 600)) {
            heartbeatSec = brokerConfig.getDefaultKeepalive();
            responseProperties.add(new MqttProperties.IntegerProperty(MqttProperties.SERVER_KEEP_ALIVE, heartbeatSec));
        }
        serverOptional(responseProperties);
        receiveMaximumOptional(clientId, variableHeader.properties());
        boolean sessionPresent = handlePreviousClient(ctx, clientId, cleanStart, version, username);
        stopSessionAndWillMessageTimeout(clientId);
        handleWillMessage(clientId, variableHeader, connectMessage);
        SessionState ss = SessionState.builder()
                .brokerId(clusterConfig.getCurrentNodeName())
                .clientId(clientId)
                .username(username)
                .version(version)
                .state(SessionState.StateEnum.ONLINE)
                .address(remoteAddress)
                .onlineTime(System.currentTimeMillis())
                .cleanStart(cleanStart)
                .keepalive(heartbeatSec)
                .propertyMap(MessageUtil.propertyMap(variableHeader.properties()))
                .build();
        sessionStore.storeSession(ss);
        connectAck(ctx, sessionPresent, responseProperties);
        log.debug("[CONNECT success: {}] -> {} connect to this mqtt server", remoteAddress, clientId);
        this.reSendMessageService.put(clientId);
    }

    private void serverOptional(MqttProperties properties) {
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.RECEIVE_MAXIMUM,
                brokerConfig.getReceiveMaximum()));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MAXIMUM_PACKET_SIZE,
                brokerConfig.getMaximumPacketSize()));
        properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.TOPIC_ALIAS_MAXIMUM,
                brokerConfig.getTopicAliasMaximum()));
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.WILDCARD_SUBSCRIPTION_AVAILABLE, brokerConfig.getWildcardSubscriptionAvailable() ? 1 : 0));
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.SUBSCRIPTION_IDENTIFIER_AVAILABLE, brokerConfig.getSubscriptionIdentifierAvailable() ? 1 : 0));
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.SHARED_SUBSCRIPTION_AVAILABLE, brokerConfig.getSharedSubscriptionAvailable() ? 1 : 0));
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.RETAIN_AVAILABLE, brokerConfig.getRetainAvailable() ? 1 : 0));
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.MAXIMUM_QOS, brokerConfig.getMaximumQos()));
    }

    private void receiveMaximumOptional(String clientId, MqttProperties properties) {
        MqttProperties.IntegerProperty receiveMaximum = (MqttProperties.IntegerProperty) properties.getProperty(MqttProperties.RECEIVE_MAXIMUM);
        if (receiveMaximum != null && receiveMaximum.value() > 0) {
            ReceiveMaximumManager.createOutbound(clientId, receiveMaximum.value());
        }
        int receiveMaximumInFlow = brokerConfig.getReceiveMaximum();
        if (receiveMaximumInFlow > 0) {
            ReceiveMaximumManager.createInbound(clientId, receiveMaximumInFlow);
        }
    }

    private void stopSessionAndWillMessageTimeout(String clientId) {
        TimerUtil.cancel(TimerType.SESSION.name() + "_" + clientId);
        TimerUtil.cancel(TimerType.WILL.name() + "_" + clientId);
    }

    protected void handleWillMessage(String clientId, MqttConnectVariableHeader variableHeader, MqttConnectMessage connectMessage) {
        if (variableHeader.isWillFlag()) {
            MqttConnectPayload payload = connectMessage.payload();
            byte[] content = payload.willMessageInBytes();
            if (content.length > 0) {
                boolean willRetain = variableHeader.isWillRetain();
                int willQos = variableHeader.willQos();
                String willTopic = payload.willTopic();
                if (!brokerConfig.getRetainAvailable() && willRetain) {
                    log.warn("retain not available, clientId: {}", clientId);
                    throw ConnectException.of(MqttConnectReturnCode.CONNECTION_REFUSED_RETAIN_NOT_SUPPORTED, "retain not available.");
                }
                if (willQos > brokerConfig.getMaximumQos()) {
                    log.warn("QoS not supported, clientId: {}", clientId);
                    throw ConnectException.of(MqttConnectReturnCode.CONNECTION_REFUSED_QOS_NOT_SUPPORTED, "QoS not supported.");
                }
                if (checkPackageSize(clientId, connectMessage.fixedHeader().remainingLength())) {
                    log.warn("exceeding packet size, clientId: {}", clientId);
                    throw ConnectException.of(MqttConnectReturnCode.CONNECTION_REFUSED_PACKET_TOO_LARGE, "exceeding packet size.");
                }
                MqttProperties properties = payload.willProperties();
                storeWillMsg(clientId, willRetain, willQos, willTopic, payload.willMessageInBytes(), MessageUtil.propertyMap(properties));
            } else {
                messageStore.clearWillAndWillRetain(clientId);
            }
        }
    }

    private boolean checkPackageSize(String clientId, int remainingLength) {
        boolean res = false;
        int packetSize = MessageUtil.getTotalPacketSize(remainingLength);
        Integer maxSize = (Integer) sessionStore.getClientProperty(clientId, MqttProperties.MAXIMUM_PACKET_SIZE);
        if (maxSize != null) {
            if (packetSize > maxSize) {
                log.warn("client max packet size error,clientId {}", clientId);
                res = true;
            }
        }
        if (packetSize > brokerConfig.getMaximumPacketSize()) {
            log.warn("server max packet size error,clientId {}", clientId);
            res = true;
        }
        return res;
    }

}
