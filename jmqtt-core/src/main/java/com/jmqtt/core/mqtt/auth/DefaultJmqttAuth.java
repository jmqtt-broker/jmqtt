package com.jmqtt.core.mqtt.auth;

import com.jmqtt.core.mqtt.auth.scram.DefaultScramPasswordVerifier;
import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import com.jmqtt.core.mqtt.auth.scram.ScramPasswordVerifier;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.config.ScramConfig;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

@Slf4j
@Getter
public class DefaultJmqttAuth implements JmqttAuth {

    private final DefaultScramPasswordVerifier scramVerifier;
    private final ScramConfig scramConfig;
    private boolean scramEnabled;

    public DefaultJmqttAuth() {
        this.scramVerifier = null;
        this.scramConfig = null;
        this.scramEnabled = false;
    }

    public DefaultJmqttAuth(BrokerConfig brokerConfig) {
        this.scramConfig = brokerConfig.getScram();
        this.scramEnabled = Boolean.TRUE.equals(this.scramConfig.getEnable());
        if (this.scramEnabled) {
            this.scramVerifier = new DefaultScramPasswordVerifier();
            if (brokerConfig.getUser() != null) {
                try {
                    for (String mechName : this.scramConfig.getSupportedMechanisms()) {
                        ScramMechanism mechanism = ScramMechanism.fromName(mechName);
                        if (mechanism == null) continue;
                        byte[] salt = new byte[this.scramConfig.getSaltLength()];
                        new java.security.SecureRandom().nextBytes(salt);
                        scramVerifier.registerUser(
                                brokerConfig.getUser(),
                                brokerConfig.getPassword(),
                                mechanism,
                                salt,
                                this.scramConfig.getIterations()
                        );
                        ScramPasswordVerifier.ScramCredentials cred = scramVerifier.getCredentials(brokerConfig.getUser(), mechanism);
                        log.info("[SCRAM] registered user='{}' mechanism='{}' iterations={} salt={} storedKey={}",
                                brokerConfig.getUser(), mechanism.getName(), this.scramConfig.getIterations(),
                                java.util.Base64.getEncoder().encodeToString(salt),
                                cred != null ? java.util.Base64.getEncoder().encodeToString(cred.storedKey()) : "null");
                    }
                } catch (Exception e) {
                    log.error("Failed to initialize SCRAM verifier", e);
                }
            }
        } else {
            this.scramVerifier = null;
        }
    }

    @Override
    public List<String> supportedEnhancedAuthMethods() {
        if (scramEnabled && scramConfig != null) {
            return scramConfig.getSupportedMechanisms();
        }
        return List.of();
    }

    @Override
    public ScramPasswordVerifier getScramVerifier() {
        return scramVerifier;
    }
}
