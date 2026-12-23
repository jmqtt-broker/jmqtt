package com.jmqtt.core.mqtt.control.handler;

import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.MqttConnectMessage;

public interface ConnectHandler {

    ConnectHandler versionVerify(int mqttVersion);

    ConnectHandler clientIdVerify(String clientId);

    ConnectHandler blackListVerify(String remoteAddr, String clientId);

    /** 认证后按真实身份（含 username）校验黑名单；默认委托认证前校验 */
    default ConnectHandler blackListVerify(String remoteAddr, String clientId, String username) {
        return blackListVerify(remoteAddr, clientId);
    }

    ConnectHandler authentication(String clientId, String userName, byte[] password, String defaultUser, String defaultPwd, boolean anonymousEnable);

    ConnectHandler keepAliveVerify(String clientId, ChannelHandlerContext ctx, int heatbeatSec);

    void verifySuccess(ChannelHandlerContext ctx, String clientId, boolean cleanStart, String remoteAddress, MqttConnectMessage connectMessage);

}
