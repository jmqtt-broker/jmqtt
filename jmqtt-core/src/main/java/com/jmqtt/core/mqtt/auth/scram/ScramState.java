package com.jmqtt.core.mqtt.auth.scram;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class ScramState {

    private String clientId;
    private String username;
    private ScramMechanism mechanism;
    private String gs2Header;
    private String clientNonce;
    private String serverNonce;
    private byte[] salt;
    private int saltLength;
    private int iterations;
    private String clientFirstMessageBare;
    private String clientFirstMessageRaw;
    private String serverFirstMessage;
    private long startTime;
    private int attempts;
    private Phase phase;

    public enum Phase {
        EXPECT_CLIENT_PROOF,
        AUTHENTICATED,
        FAILED
    }

    public boolean isExpired(int timeoutSec) {
        return (System.currentTimeMillis() - startTime) > (timeoutSec * 1000L);
    }

    public boolean exceedAttempts(int maxAttempts) {
        return attempts >= maxAttempts;
    }

    public void markFailed() {
        this.phase = Phase.FAILED;
    }

    public void markAuthenticated() {
        this.phase = Phase.AUTHENTICATED;
    }
}
