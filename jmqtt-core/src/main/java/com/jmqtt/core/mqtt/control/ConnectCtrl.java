package com.jmqtt.core.mqtt.control;

import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.exception.ConnectException;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthConfig;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthVerifier;
import com.jmqtt.core.mqtt.auth.scram.AuthCode;
import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import com.jmqtt.core.mqtt.auth.scram.ScramServer;
import com.jmqtt.core.mqtt.auth.scram.ScramState;
import com.jmqtt.core.mqtt.auth.scram.ScramPasswordVerifier;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.config.ScramConfig;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.control.dispatcher.ReSendDispatcher;
import com.jmqtt.core.mqtt.control.handler.ConnectHandler;
import com.jmqtt.core.mqtt.control.handler.Mqtt_3_4_connect;
import com.jmqtt.core.mqtt.control.handler.Mqtt_5_connect;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.helper.ChannelHelper;
import com.jmqtt.core.netty.helper.ChannelUtil;
import com.jmqtt.core.netty.session.ClientManager;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.*;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

@Slf4j
public class ConnectCtrl extends BaseCtrl {

    protected final Map<Byte, ConnectHandler> connectHandlerMap;

    private final ReSendDispatcher reSendMessageService;

    private final Semaphore connectSemaphore;

    private final ScramConfig scramConfig;

    public ConnectCtrl(JmqttAuth jmqttAuth, BrokerConfig brokerConfig, ClusterConfig clusterConfig,
                       ScramConfig scramConfig, SessionStore sessionStore,
                       MessageStore messageStore, SubscriptionMatcher subscriptionMatcher,
                       MessageDispatcher messageDispatcher) {
        super(jmqttAuth, brokerConfig, clusterConfig, sessionStore, messageStore, subscriptionMatcher, messageDispatcher);
        this.reSendMessageService = new ReSendDispatcher(sessionStore, messageStore);
        this.scramConfig = scramConfig != null ? scramConfig : new ScramConfig();
        Mqtt_3_4_connect mqtt_3_4_connect = new Mqtt_3_4_connect(jmqttAuth, brokerConfig, clusterConfig,
                sessionStore, messageStore, subscriptionMatcher, reSendMessageService);
        Mqtt_5_connect mqtt_5_connect = new Mqtt_5_connect(jmqttAuth, brokerConfig, clusterConfig, sessionStore,
                messageStore, subscriptionMatcher, reSendMessageService);
        this.connectHandlerMap = Map.of(
                MqttVersion.MQTT_3_1.protocolLevel(), mqtt_3_4_connect,
                MqttVersion.MQTT_3_1_1.protocolLevel(), mqtt_3_4_connect,
                MqttVersion.MQTT_5.protocolLevel(), mqtt_5_connect
        );
        int permits = brokerConfig.getConnectConcurrency() != null ? brokerConfig.getConnectConcurrency() : 2000;
        this.connectSemaphore = new Semaphore(permits);
    }

    @Override
    public void processCtrl(ChannelHandlerContext ctx, MqttMessage mqttMessage) {
        MqttConnectMessage connectMessage = (MqttConnectMessage) mqttMessage;
        MqttConnectVariableHeader variableHeader = connectMessage.variableHeader();
        int mqttVersion = variableHeader.version();
        String clientId = connectMessage.payload().clientIdentifier();
        boolean cleanStart = variableHeader.isCleanSession();
        String userName = connectMessage.payload().userName();
        byte[] password = connectMessage.payload().passwordInBytes();
        boolean sessionPresent = false;
        String remoteAddress = ChannelHelper.getRemoteAddr(ctx.channel());

        boolean acquired = false;
        try {
            acquired = connectSemaphore.tryAcquire(100, TimeUnit.MILLISECONDS);
            if (!acquired) {
                log.warn("CONNECT dropped — broker busy (permits={}). remoteAddr={}, clientId={}",
                        connectSemaphore.availablePermits(), remoteAddress, clientId);
                MqttConnectReturnCode busyCode = (mqttVersion == MqttVersion.MQTT_5.protocolLevel())
                        ? MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_BUSY
                        : MqttConnectReturnCode.CONNECTION_REFUSED_UNSPECIFIED_ERROR;
                ctx.writeAndFlush(MessageUtil.getConnectAckMessage(busyCode, false, null))
                        .addListener(future -> { if (future.isDone()) ctx.close(); });
                return;
            }

            ConnectHandler handler = connectHandlerMap.get((byte) mqttVersion);
            if (handler == null) {
                throw ConnectException.of(MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION, "authentication failed! protocol version not supported.");
            }

            if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()) {
                String authMethod = getAuthMethod(variableHeader.properties());
                byte[] authData = getAuthData(variableHeader.properties());
                if (authMethod != null) {
                    handleEnhancedAuth(ctx, connectMessage, handler, authMethod, authData,
                            clientId, remoteAddress);
                    return;
                }
            }

            String remoteIp = ChannelHelper.getRemoteIp(ctx.channel());
            handler.versionVerify(mqttVersion)
                    .clientIdVerify(clientId)
                    .blackListVerify(remoteIp, clientId);
            // REPLACE 模式跳过本地密码校验；内置管理员与匿名连接仍走本地策略
            if (!shouldSkipLocalPassword(userName, password)) {
                handler.authentication(clientId, userName, password,
                        brokerConfig.getUser(), brokerConfig.getPassword(), brokerConfig.getAnonymous());
            }
            // 阶段 2：认证后按真实 username 复核黑名单（含 SCRAM 之外的常规认证路径）
            handler.blackListVerify(remoteIp, clientId, userName);
            if (!jmqttAuth.connectVerify(clientId, userName)) {
                throw ConnectException.of(
                        mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                                ? MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5
                                : MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD,
                        "authentication failed! client not authorized.");
            }
            // 外部 HTTP 认证：内置管理员豁免、匿名连接豁免，拒绝时按版本返回 CONNACK 拒绝码
            ExternalAuthVerifier.verify(clientId, userName, password, remoteIp, mqttVersion,
                    cleanStart, variableHeader.keepAliveTimeSeconds(), brokerConfig);
            handler.keepAliveVerify(clientId, ctx, variableHeader.keepAliveTimeSeconds())
                    .verifySuccess(ctx, clientId, cleanStart, remoteAddress, connectMessage);
        } catch (ConnectException e) {
            log.warn("connect failure, remoteAddress = {}, clientId = {}, returnCode = {}, reasonString = {}", remoteAddress, clientId, e.getReasonCode(), e.getReasonString());
            MqttConnAckMessage ackMessage = MessageUtil.getConnectAckMessage(e.getReasonCode(), sessionPresent, null);
            ctx.writeAndFlush(ackMessage).addListener(future -> {
                if (future.isDone()) {
                    ctx.close();
                }
            });
            ClientManager.removeClient(clientId);
        } catch (Exception e) {
            log.warn("connect failure, server error, remoteAddress = {}, clientId = {}", remoteAddress, clientId, e);
            MqttConnAckMessage ackMessage = MessageUtil.getConnectAckMessage(MqttConnectReturnCode.CONNECTION_REFUSED_UNSPECIFIED_ERROR, sessionPresent, null);
            ctx.writeAndFlush(ackMessage).addListener(future -> {
                if (future.isDone()) {
                    ctx.close();
                }
            });
            ClientManager.removeClient(clientId);
        } finally {
            if (acquired) {
                connectSemaphore.release();
            }
        }
    }

    /** REPLACE 模式下仅跳过普通客户端的本地密码校验；内置管理员与匿名连接仍按本地策略处理 */
    private boolean shouldSkipLocalPassword(String username, byte[] password) {
        ExternalAuthConfig ext = brokerConfig.getExternalAuth();
        if (ext == null || !ext.isEnabled()
                || !ExternalAuthConfig.MODE_REPLACE.equalsIgnoreCase(ext.getMode())) {
            return false;
        }
        String builtin = brokerConfig.getUser();
        if (builtin != null && builtin.equals(username)) {
            return false;
        }
        boolean noUsername = username == null || username.isBlank();
        boolean noPassword = password == null || password.length == 0;
        return !(noUsername && noPassword);
    }

    private void handleEnhancedAuth(ChannelHandlerContext ctx, MqttConnectMessage connectMessage,
                                     ConnectHandler handler, String authMethod, byte[] authData,
                                     String clientId, String remoteAddress) {
        String remoteIp = ChannelHelper.getRemoteIp(ctx.channel());
        try {
            handler.versionVerify(MqttVersion.MQTT_5.protocolLevel())
                    .clientIdVerify(clientId)
                    .blackListVerify(remoteIp, clientId);
        } catch (ConnectException e) {
            ctx.writeAndFlush(MessageUtil.getConnectAckMessage(e.getReasonCode(), false, null))
                    .addListener(future -> { if (future.isDone()) ctx.close(); });
            return;
        }

        List<String> supportedMethods = jmqttAuth.supportedEnhancedAuthMethods();
        if (supportedMethods == null || !supportedMethods.contains(authMethod)) {
            log.warn("Unsupported auth method: {}, clientId={}", authMethod, clientId);
            ctx.writeAndFlush(MessageUtil.getConnectAckMessage(
                    MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD, false, null))
                    .addListener(future -> { if (future.isDone()) ctx.close(); });
            return;
        }

        ScramMechanism mechanism = ScramMechanism.fromName(authMethod);
        if (mechanism == null) {
            ctx.writeAndFlush(MessageUtil.getConnectAckMessage(
                    MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD, false, null))
                    .addListener(future -> { if (future.isDone()) ctx.close(); });
            return;
        }

        if (authData == null) {
            log.warn("Missing auth data in CONNECT for enhanced auth, clientId={}", clientId);
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
            ctx.close();
            return;
        }

        try {
            ScramServer scramServer = new ScramServer(mechanism);
            String clientFirstMessage = new String(authData, StandardCharsets.UTF_8);
            ScramState state = scramServer.parseClientFirstMessage(clientFirstMessage);
            state.setClientId(clientId);
            // 阶段 1b：SCRAM 用户名已可知，提前拦截已封禁用户，避免无谓 SCRAM 校验开销
            try {
                handler.blackListVerify(remoteIp, clientId, state.getUsername());
            } catch (ConnectException banned) {
                ctx.writeAndFlush(MessageUtil.getConnectAckMessage(banned.getReasonCode(), false, null))
                        .addListener(future -> { if (future.isDone()) ctx.close(); });
                return;
            }

            ScramPasswordVerifier verifier = jmqttAuth.getScramVerifier();
            if (verifier == null) {
                log.warn("SCRAM verifier not available, clientId={}", clientId);
                ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
                ctx.close();
                return;
            }
            ScramPasswordVerifier.ScramCredentials credentials = verifier.getCredentials(state.getUsername(), mechanism);
            if (credentials == null) {
                log.warn("User not found in SCRAM verifier: {}, mechanism={}", state.getUsername(), mechanism.getName());
                ctx.writeAndFlush(MessageUtil.getConnectAckMessage(
                        MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD, false, null))
                        .addListener(future -> { if (future.isDone()) ctx.close(); });
                return;
            }

            String serverFirstMessage = scramServer.handleClientFirst(state, credentials);

            ctx.channel().attr(ChannelUtil.SCRAM_STATE_KEY).set(state);
            ctx.channel().attr(ChannelUtil.AUTH_PENDING_KEY).set(true);
            ctx.channel().attr(ChannelUtil.PENDING_CLIENT_ID_KEY).set(clientId);
            ctx.channel().attr(ChannelUtil.CONNECT_MESSAGE_KEY).set(connectMessage);
            ctx.channel().attr(ChannelUtil.CONNECT_HANDLER_KEY).set(handler);

            byte[] responseData = serverFirstMessage.getBytes(StandardCharsets.UTF_8);
            ctx.writeAndFlush(MessageUtil.getAuthMessage(AuthCode.CONTINUE.getReasonCode(), mechanism.getName(), responseData));
            log.debug("Enhanced SCRAM auth started for clientId={}, mechanism={}, user={}",
                    clientId, mechanism.getName(), state.getUsername());
        } catch (Exception e) {
            log.warn("Failed to start enhanced auth, clientId={}, error={}", clientId, e.getMessage());
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
            ctx.close();
        }
    }

    private String getAuthMethod(MqttProperties properties) {
        if (properties == null) return null;
        MqttProperties.StringProperty prop = (MqttProperties.StringProperty) properties.getProperty(
                MqttProperties.AUTHENTICATION_METHOD);
        return prop != null ? prop.value() : null;
    }

    private byte[] getAuthData(MqttProperties properties) {
        if (properties == null) return null;
        MqttProperties.BinaryProperty prop = (MqttProperties.BinaryProperty) properties.getProperty(
                MqttProperties.AUTHENTICATION_DATA);
        return prop != null ? prop.value() : null;
    }

}
