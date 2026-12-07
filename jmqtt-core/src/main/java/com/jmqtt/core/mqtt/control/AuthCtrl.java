package com.jmqtt.core.mqtt.control;

import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.auth.scram.AuthCode;
import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import com.jmqtt.core.mqtt.auth.scram.ScramServer;
import com.jmqtt.core.mqtt.auth.scram.ScramState;
import com.jmqtt.core.mqtt.auth.scram.ScramPasswordVerifier;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.config.ScramConfig;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.control.handler.ConnectHandler;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.helper.ChannelHelper;
import com.jmqtt.core.netty.session.ClientManager;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.*;
import io.netty.util.AttributeKey;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class AuthCtrl extends BaseCtrl {

    public static final AttributeKey<ScramState> SCRAM_STATE_KEY = AttributeKey.valueOf("jmqtt.scram.state");
    public static final AttributeKey<String> PENDING_CLIENT_ID_KEY = AttributeKey.valueOf("jmqtt.pending.clientId");
    public static final AttributeKey<Boolean> AUTH_PENDING_KEY = AttributeKey.valueOf("jmqtt.auth.pending");
    public static final AttributeKey<MqttVersion> AUTH_MQTT_VERSION_KEY = AttributeKey.valueOf("jmqtt.auth.mqtt.version");
    public static final AttributeKey<MqttConnectMessage> CONNECT_MESSAGE_KEY = AttributeKey.valueOf("jmqtt.connect.message");
    public static final AttributeKey<ConnectHandler> CONNECT_HANDLER_KEY = AttributeKey.valueOf("jmqtt.connect.handler");
    public static final AttributeKey<MqttProperties> CONNACK_AUTH_PROPS_KEY = AttributeKey.valueOf("jmqtt.connack.auth.props");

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
        Boolean authPending = ctx.channel().attr(AUTH_PENDING_KEY).get();
        if (authPending == null || !authPending) {
            log.warn("AUTH received without pending auth, remoteAddr={}", ctx.channel().remoteAddress());
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x82));
            ctx.close();
            return;
        }

        ScramState state = ctx.channel().attr(SCRAM_STATE_KEY).get();
        if (state == null || state.getPhase() == ScramState.Phase.FAILED
                || state.getPhase() == ScramState.Phase.AUTHENTICATED) {
            log.warn("AUTH received but ScramState is invalid, phase={}, remoteAddr={}",
                    state != null ? state.getPhase() : "null", ctx.channel().remoteAddress());
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x82));
            ctx.close();
            return;
        }

        if (state.isExpired(scramConfig.getAuthTimeoutSec())) {
            log.warn("SCRAM auth timeout, clientId={}", state.getClientId());
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x82));
            ctx.close();
            return;
        }

        MqttReasonCodeAndPropertiesVariableHeader variableHeader =
                (MqttReasonCodeAndPropertiesVariableHeader) mqttMessage.variableHeader();
        byte reasonCode = variableHeader.reasonCode();
        MqttProperties properties = variableHeader.properties();
        if (properties == null) {
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x82));
            ctx.close();
            return;
        }

        String authMethod = null;
        byte[] authData = null;
        for (MqttProperties.MqttProperty<?> prop : properties.listAll()) {
            if (prop.propertyId() == MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value()) {
                authMethod = (String) prop.value();
            } else if (prop.propertyId() == MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value()) {
                authData = (byte[]) prop.value();
            }
        }

        if (authMethod == null || !authMethod.equals(state.getMechanism().getName())) {
            log.warn("AUTH method mismatch, expected={}, got={}", state.getMechanism().getName(), authMethod);
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x8C));
            ctx.close();
            return;
        }

        try {
            AuthCode authCode = AuthCode.fromCode(reasonCode);
            if (authCode == null) {
                log.warn("Unexpected AUTH reason code: {}", reasonCode);
                ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x82));
                ctx.close();
                return;
            }
            switch (authCode) {
                case CONTINUE -> handleContinue(ctx, state, authData);
                case RE_AUTHENTICATE -> handleReAuthenticate(ctx, state, authData);
                default -> {
                    log.warn("AUTH {} not handled in enhanced auth context", authCode);
                    ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x82));
                    ctx.close();
                }
            }
        } catch (Exception e) {
            log.warn("SCRAM auth failed: {}, clientId={}", e.getMessage(), state.getClientId());
            state.markFailed();
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x86));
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

            MqttConnectMessage connectMessage = ctx.channel().attr(CONNECT_MESSAGE_KEY).get();
            ConnectHandler handler = ctx.channel().attr(CONNECT_HANDLER_KEY).get();
            state.markAuthenticated();
            ctx.channel().attr(AUTH_PENDING_KEY).set(false);

            MqttProperties connackAuthProps = new MqttProperties();
            connackAuthProps.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), mechanism.getName()));
            connackAuthProps.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), responseData));
            ctx.channel().attr(CONNACK_AUTH_PROPS_KEY).set(connackAuthProps);

            log.info("SCRAM auth success, clientId={}, mechanism={}, user={}", clientId, mechanism.getName(), state.getUsername());

            MqttConnectVariableHeader variableHeader = connectMessage.variableHeader();
            boolean cleanStart = variableHeader.isCleanSession();
            String remoteAddress = ChannelHelper.getRemoteAddr(ctx.channel());

            handler.keepAliveVerify(clientId, ctx, variableHeader.keepAliveTimeSeconds())
                    .verifySuccess(ctx, clientId, cleanStart, remoteAddress, connectMessage);

            ctx.channel().attr(SCRAM_STATE_KEY).set(null);
            ctx.channel().attr(PENDING_CLIENT_ID_KEY).set(null);
            ctx.channel().attr(CONNECT_MESSAGE_KEY).set(null);
            ctx.channel().attr(CONNECT_HANDLER_KEY).set(null);
            ctx.channel().attr(CONNACK_AUTH_PROPS_KEY).set(null);
        } else {
            throw new IllegalArgumentException("unexpected phase: " + state.getPhase());
        }
    }

    private void handleReAuthenticate(ChannelHandlerContext ctx, ScramState state, byte[] authData) {
        log.info("Re-authenticate requested by clientId={}", state.getClientId());
        ScramMechanism mechanism = state.getMechanism();
        ScramServer scramServer = new ScramServer(mechanism);
        ScramState newState = scramServer.parseClientFirstMessage(
                new String(authData, java.nio.charset.StandardCharsets.UTF_8));
        newState.setClientId(state.getClientId());

        ScramPasswordVerifier verifier = jmqttAuth.getScramVerifier();
        ScramPasswordVerifier.ScramCredentials credentials = verifier.getCredentials(newState.getUsername(), mechanism);
        if (credentials == null) {
            ctx.writeAndFlush(MessageUtil.getDisconnectMessage((byte) 0x86));
            ctx.close();
            return;
        }

        String serverFirstMessage = scramServer.handleClientFirst(newState, credentials);
        byte[] responseData = serverFirstMessage.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        ctx.channel().attr(SCRAM_STATE_KEY).set(newState);
        ctx.writeAndFlush(MessageUtil.getAuthMessage(AuthCode.CONTINUE.getReasonCode(), mechanism.getName(), responseData));
    }

}
