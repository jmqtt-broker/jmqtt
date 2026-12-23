package com.jmqtt.core.exception;

import com.jmqtt.core.mqtt.helper.Reason;
import lombok.Getter;

/**
 * ACL 拒绝异常：ackSent=true 表示已向 MQTT5 客户端回过 PUBACK/PUBREC 0x87，
 * 调用方不应再发送 DISCONNECT 关闭连接。
 */
@Getter
public class AclDeniedException extends BrokerException {

    private final boolean ackSent;

    private AclDeniedException(boolean ackSent) {
        super(Reason.NOT_AUTHORIZED);
        this.ackSent = ackSent;
    }

    public static AclDeniedException of(boolean ackSent) {
        return new AclDeniedException(ackSent);
    }
}
