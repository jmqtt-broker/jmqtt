package com.jmqtt.core.mqtt.auth.scram;

import lombok.AllArgsConstructor;
import lombok.Getter;

public interface ScramPasswordVerifier {

    ScramCredentials getCredentials(String username);

    record ScramCredentials(
            byte[] salt,
            int iterations,
            byte[] saltedPassword,
            byte[] serverKey,
            byte[] storedKey
    ) {
    }
}
