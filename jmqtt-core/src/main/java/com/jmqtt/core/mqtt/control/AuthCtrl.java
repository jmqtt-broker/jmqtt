package com.jmqtt.core.mqtt.control;

import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.exception.ConnectException;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthVerifier;
import com.jmqtt.core.mqtt.auth.scram.*;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.config.ScramConfig;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.control.handler.ConnectHandler;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.helper.ChannelHelper;
import com.jmqtt.core.netty.helper.ChannelUtil;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.*;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;

@Slf4j
public class AuthCtrl extends BaseCtrl {

    private final ScramConfig scramConfig;

    public AuthCtrl(JmqttAuth jmqttAuth, BrokerConfig brokerConfig, ClusterConfig clusterConfig,
                    ScramConfig scramConfig, SessionStore sessionStore,
                    MessageStore messageStore, SubscriptionMatcher subscriptionMatcher,
                    MessageDispatcher messageDispatcher) {
        super(jmqttAuth, brokerConfig, clusterConfig, sessionStore, messageStore, subscriptionMatcher, messageDispatcher);
        this.scramConfig = scramConfig != null ? scramConfig : new ScramConfig();
    }

    @Override
    public void processCtrl(ChannelHandlerContext ctx, MqttMessage mqttMessage) {
        Boolean authPending = ctx.channel().attr(ChannelUtil.AUTH_PENDING_KEY).get();
        if (authPending == null || !authPending) {
            log.warn("AUTH received without pending auth, remoteAddr={}", ctx.channel().remoteAddress());
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
            ctx.close();
            return;
        }

        ScramState state = ctx.channel().attr(ChannelUtil.SCRAM_STATE_KEY).get();
        if (state == null || state.getPhase() == ScramState.Phase.FAILED
                || state.getPhase() == ScramState.Phase.AUTHENTICATED) {
            log.warn("AUTH received but ScramState is invalid, phase={}, remoteAddr={}",
                    state != null ? state.getPhase() : "null", ctx.channel().remoteAddress());
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
            ctx.close();
            return;
        }

        if (state.isExpired(scramConfig.getAuthTimeoutSec())) {
            log.warn("SCRAM auth timeout, clientId={}", state.getClientId());
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
            ctx.close();
            return;
        }

        MqttReasonCodeAndPropertiesVariableHeader variableHeader =
                (MqttReasonCodeAndPropertiesVariableHeader) mqttMessage.variableHeader();
        byte reasonCode = variableHeader.reasonCode();
        MqttProperties properties = variableHeader.properties();
        if (properties == null) {
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
            ctx.close();
            return;
        }

        String authMethod = null;
        byte[] authData = null;
        for (MqttProperties.MqttProperty<?> prop : properties.listAll()) {
            if (prop.propertyId() == MqttProperties.AUTHENTICATION_METHOD) {
                authMethod = (String) prop.value();
            } else if (prop.propertyId() == MqttProperties.AUTHENTICATION_DATA) {
                authData = (byte[]) prop.value();
            }
        }

        if (authMethod == null || !authMethod.equals(state.getMechanism().getName())) {
            log.warn("AUTH method mismatch, expected={}, got={}", state.getMechanism().getName(), authMethod);
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.BAD_AUTHENTICATION_METHOD));
            ctx.close();
            return;
        }

        try {
            AuthCode authCode = AuthCode.fromCode(reasonCode);
            if (authCode == null) {
                log.warn("Unexpected AUTH reason code: {}", reasonCode);
                ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
                ctx.close();
                return;
            }
            switch (authCode) {
                case CONTINUE -> handleContinue(ctx, state, authData);
                case RE_AUTHENTICATE -> handleReAuthenticate(ctx, state, authData);
                default -> {
                    log.warn("AUTH {} not handled in enhanced auth context", authCode);
                    ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.PROTOCOL_ERROR));
                    ctx.close();
                }
            }
        } catch (Exception e) {
            log.warn("SCRAM auth failed: {}, clientId={}", e.getMessage(), state.getClientId());
            state.markFailed();
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.BAD_USER_NAME_OR_PASSWORD));
            ctx.close();
        }
    }

    private void handleContinue(ChannelHandlerContext ctx, ScramState state, byte[] authData) {
        ScramMechanism mechanism = state.getMechanism();
        ScramServer scramServer = new ScramServer(mechanism);
        ScramPasswordVerifier verifier = jmqttAuth.getScramVerifier();

        if (state.getPhase() == ScramState.Phase.EXPECT_CLIENT_PROOF) {
            if (authData == null) {
                throw new IllegalArgumentException("missing auth data for client proof");
            }
            String clientProof = new String(authData, java.nio.charset.StandardCharsets.UTF_8);
            String serverSignature = scramServer.handleClientProof(state, clientProof, verifier);
            byte[] responseData = serverSignature.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            String clientId = state.getClientId();

            MqttConnectMessage connectMessage = ctx.channel().attr(ChannelUtil.CONNECT_MESSAGE_KEY).get();
            ConnectHandler handler = ctx.channel().attr(ChannelUtil.CONNECT_HANDLER_KEY).get();
            state.markAuthenticated();
            ctx.channel().attr(ChannelUtil.AUTH_PENDING_KEY).set(false);

            MqttProperties connackAuthProps = new MqttProperties();
            connackAuthProps.add(new MqttProperties.StringProperty(
                    MqttProperties.AUTHENTICATION_METHOD, mechanism.getName()));
            connackAuthProps.add(new MqttProperties.BinaryProperty(
                    MqttProperties.AUTHENTICATION_DATA, responseData));
            ctx.channel().attr(ChannelUtil.CONNACK_AUTH_PROPS_KEY).set(connackAuthProps);

            log.debug("SCRAM auth success, clientId={}, mechanism={}, user={}", clientId, mechanism.getName(), state.getUsername());

            MqttConnectVariableHeader variableHeader = connectMessage.variableHeader();
            boolean cleanStart = variableHeader.isCleanSession();
            String remoteAddress = ChannelHelper.getRemoteAddr(ctx.channel());

            // SCRAM 认证身份来自 SCRAM 用户名，而非 CONNECT payload.userName；
            // 先写入 Channel 供后续 ACL 判定与 SessionState 绑定，再做 CONNECT 级 ACL 校验。
            String scramUsername = state.getUsername();
            ChannelUtil.setUsername(ctx.channel(), scramUsername);
            try {
                handler.blackListVerify(ChannelHelper.getRemoteIp(ctx.channel()), clientId, scramUsername);
            } catch (ConnectException banned) {
                log.warn("CONNECT denied by blacklist, clientId={}, username={}", clientId, scramUsername);
                ctx.writeAndFlush(MessageUtil.getConnectAckMessage(banned.getReasonCode(), false, null))
                        .addListener(future -> { if (future.isDone()) ctx.close(); });
                return;
            }
            if (!jmqttAuth.connectVerify(clientId, scramUsername)) {
                log.warn("CONNECT denied by ACL, clientId={}, username={}", clientId, scramUsername);
                clearPendingAuth(ctx);
                ctx.writeAndFlush(MessageUtil.getConnectAckMessage(
                        MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5, false, null))
                        .addListener(future -> { if (future.isDone()) ctx.close(); });
                return;
            }
            try {
                ExternalAuthVerifier.verify(clientId, scramUsername, null,
                        ChannelHelper.getRemoteIp(ctx.channel()), MqttVersion.MQTT_5.protocolLevel(),
                        cleanStart, variableHeader.keepAliveTimeSeconds(), brokerConfig);
            } catch (ConnectException denied) {
                log.warn("CONNECT denied by external auth, clientId={}, username={}, code={}",
                        clientId, scramUsername, denied.getReasonCode());
                clearPendingAuth(ctx);
                ctx.writeAndFlush(MessageUtil.getConnectAckMessage(denied.getReasonCode(), false, null))
                        .addListener(future -> { if (future.isDone()) ctx.close(); });
                return;
            }

            handler.keepAliveVerify(clientId, ctx, variableHeader.keepAliveTimeSeconds())
                    .verifySuccess(ctx, clientId, cleanStart, remoteAddress, connectMessage);

            clearPendingAuth(ctx);
        } else {
            throw new IllegalArgumentException("unexpected phase: " + state.getPhase());
        }
    }

    private static void clearPendingAuth(ChannelHandlerContext ctx) {
        ctx.channel().attr(ChannelUtil.SCRAM_STATE_KEY).set(null);
        ctx.channel().attr(ChannelUtil.PENDING_CLIENT_ID_KEY).set(null);
        ctx.channel().attr(ChannelUtil.CONNECT_MESSAGE_KEY).set(null);
        ctx.channel().attr(ChannelUtil.CONNECT_HANDLER_KEY).set(null);
        ctx.channel().attr(ChannelUtil.CONNACK_AUTH_PROPS_KEY).set(null);
    }

    private void handleReAuthenticate(ChannelHandlerContext ctx, ScramState state, byte[] authData) {
        log.info("Re-authenticate requested by clientId={}", state.getClientId());
        ScramMechanism mechanism = state.getMechanism();
        ScramServer scramServer = new ScramServer(mechanism);
        ScramState newState = scramServer.parseClientFirstMessage(
                new String(authData, StandardCharsets.UTF_8));
        newState.setClientId(state.getClientId());

        ScramPasswordVerifier verifier = jmqttAuth.getScramVerifier();
        ScramPasswordVerifier.ScramCredentials credentials = verifier.getCredentials(newState.getUsername(), mechanism);
        if (credentials == null) {
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage(Reason.BAD_USER_NAME_OR_PASSWORD));
            ctx.close();
            return;
        }

        String serverFirstMessage = scramServer.handleClientFirst(newState, credentials);
        byte[] responseData = serverFirstMessage.getBytes(StandardCharsets.UTF_8);
        ctx.channel().attr(ChannelUtil.SCRAM_STATE_KEY).set(newState);
        ctx.writeAndFlush(MessageUtil.getAuthMessage(AuthCode.CONTINUE.getReasonCode(), mechanism.getName(), responseData));
    }

}
