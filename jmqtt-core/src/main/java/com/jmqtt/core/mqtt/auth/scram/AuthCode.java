package com.jmqtt.core.mqtt.auth.scram;

import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public enum AuthCode {

    SUCCESS((byte) 0x00, "Success"),
    CONTINUE((byte) 0x18, "Continue authentication"),
    RE_AUTHENTICATE((byte) 0x19, "Re-authenticate"),

    ;

    private final byte reasonCode;

    private final String reasonString;

    public static AuthCode fromCode(byte code) {
        for (AuthCode ac : values()) {
            if (ac.reasonCode == code) return ac;
        }
        return null;
    }

}
