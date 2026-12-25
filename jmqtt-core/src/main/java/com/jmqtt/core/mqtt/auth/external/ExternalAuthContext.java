package com.jmqtt.core.mqtt.auth.external;

import lombok.Getter;
import lombok.Setter;

import java.nio.charset.StandardCharsets;

/** 外部 HTTP 认证请求上下文 */
@Getter
@Setter
public class ExternalAuthContext {

    private String clientId;
    private String username;
    /** MQTT CONNECT 中的原始密码字节，可能为 null */
    private byte[] password;
    private String remoteIp;
    private int protocolVersion;
    private boolean cleanStart;
    private int keepAlive;

    public String passwordAsString() {
        return password == null ? "" : new String(password, StandardCharsets.UTF_8);
    }
}
