package com.jmqtt.core.mqtt.auth.scram;

public interface ScramPasswordVerifier {

    ScramCredentials getCredentials(String username, ScramMechanism mechanism);

    default ScramCredentials getCredentials(String username) {
        return null;
    }

    record ScramCredentials(
            byte[] salt,
            int iterations,
            byte[] saltedPassword,
            byte[] serverKey,
            byte[] storedKey
    ) {
    }
}
