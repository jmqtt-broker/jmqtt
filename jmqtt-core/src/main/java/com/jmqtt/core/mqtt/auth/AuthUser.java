package com.jmqtt.core.mqtt.auth;

public record AuthUser(String username, String password, Boolean admin) {
}
