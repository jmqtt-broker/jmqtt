package com.jmqtt.boot.starter.exception;

import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

@Getter
@Setter
@Slf4j
public class JmqttWebException extends RuntimeException {

    public JmqttWebException() {
        this(null);
    }

    public JmqttWebException(String message) {
        super(message);
    }

    public static JmqttWebException of(String message) {
        return new JmqttWebException(message);
    }


}
