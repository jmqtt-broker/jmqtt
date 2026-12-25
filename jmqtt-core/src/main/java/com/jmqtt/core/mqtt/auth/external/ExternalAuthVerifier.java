package com.jmqtt.core.mqtt.auth.external;

import com.jmqtt.core.exception.ConnectException;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import lombok.extern.slf4j.Slf4j;

/**
 * 外部 HTTP 认证挂载点：负责内置管理员豁免、匿名连接豁免与版本化拒绝码映射。
 * 常规 CONNECT 与 SCRAM 增强认证共用此入口。
 */
@Slf4j
public final class ExternalAuthVerifier {

    private ExternalAuthVerifier() {
    }

    /**
     * 若启用外部认证且当前连接不在豁免范围内，则执行 HTTP 认证；
     * 拒绝时抛 ConnectException（由上层统一转为 CONNACK 并关闭连接）。
     */
    public static void verify(String clientId, String username, byte[] password,
                              String remoteIp, int protocolVersion, boolean cleanStart, int keepAlive,
                              BrokerConfig brokerConfig) {
        if (brokerConfig == null) {
            return;
        }
        ExternalAuthConfig cfg = brokerConfig.getExternalAuth();
        if (cfg == null || !cfg.isEnabled()) {
            return;
        }
        // 内置管理员无论 APPEND / REPLACE 均走本地密码校验，不调用外部服务，避免外部故障锁死管理员
        String builtinUser = brokerConfig.getUser();
        if (builtinUser != null && builtinUser.equals(username)) {
            log.debug("[ExternalAuth] bypass builtin admin, clientId={}, username={}", clientId, username);
            return;
        }
        // 匿名连接由 broker.anonymous 控制，不调用外部服务
        boolean noUsername = username == null || username.isBlank();
        boolean noPassword = password == null || password.length == 0;
        if (noUsername && noPassword) {
            log.debug("[ExternalAuth] bypass anonymous connection, clientId={}", clientId);
            return;
        }

        ExternalAuthContext ctx = new ExternalAuthContext();
        ctx.setClientId(clientId);
        ctx.setUsername(username);
        ctx.setPassword(password);
        ctx.setRemoteIp(remoteIp);
        ctx.setProtocolVersion(protocolVersion);
        ctx.setCleanStart(cleanStart);
        ctx.setKeepAlive(keepAlive);

        ExternalAuthDecision decision = ExternalAuthClient.getInstance().verify(cfg, ctx, false);
        if (decision.isSkipped() || decision.isAllowed()) {
            return;
        }
        boolean isMqtt5 = protocolVersion == 5;
        MqttConnectReturnCode code;
        String reason;
        if (decision.isCacheable()) {
            // 明确的业务拒绝（200 allow=false / 401 / 403）
            code = isMqtt5 ? MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5
                    : MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED;
            reason = "authentication failed! external http auth denied."
                    + (decision.getMessage() == null || decision.getMessage().isBlank()
                    ? "" : " " + decision.getMessage());
        } else {
            // 超时 / 5xx / 非 JSON / 连接失败，且 failPolicy=DENY
            code = isMqtt5 ? MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE_5
                    : MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE;
            reason = "authentication failed! external http auth unavailable (" + decision.getReason() + ").";
        }
        log.warn("[ExternalAuth] CONNECT rejected, clientId={}, username={}, code={}, reason={}, elapsedMs={}, fromCache={}",
                clientId, username, code, reason, decision.getElapsedMs(), decision.isFromCache());
        throw ConnectException.of(code, reason);
    }
}
