package com.jmqtt.core.mqtt.auth;

import com.jmqtt.core.mqtt.auth.scram.DefaultScramPasswordVerifier;
import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import com.jmqtt.core.mqtt.auth.scram.ScramPasswordVerifier;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.config.ScramConfig;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

@Slf4j
public class DefaultJmqttAuth implements JmqttAuth {

    private final DefaultScramPasswordVerifier scramVerifier;
    private final ScramConfig scramConfig;
    private boolean scramEnabled;

    public DefaultJmqttAuth() {
        this.scramVerifier = null;
        this.scramConfig = null;
        this.scramEnabled = false;
    }

    public DefaultJmqttAuth(BrokerConfig brokerConfig, ScramConfig scramConfig) {
        this.scramConfig = scramConfig != null ? scramConfig : new ScramConfig();
        this.scramEnabled = Boolean.TRUE.equals(this.scramConfig.getEnable());
        if (this.scramEnabled) {
            this.scramVerifier = new DefaultScramPasswordVerifier();
            if (brokerConfig != null && brokerConfig.getUser() != null) {
                try {
                    ScramMechanism mechanism = ScramMechanism.SCRAM_SHA_256;
                    byte[] salt = new byte[this.scramConfig.getSaltLength()];
                    new java.security.SecureRandom().nextBytes(salt);
                    scramVerifier.registerUser(
                            brokerConfig.getUser(),
                            brokerConfig.getPassword(),
                            mechanism,
                            salt,
                            this.scramConfig.getIterations()
                    );
                    log.info("SCRAM verifier initialized for default user: {}", brokerConfig.getUser());
                } catch (Exception e) {
                    log.error("Failed to initialize SCRAM verifier", e);
                }
            }
        } else {
            this.scramVerifier = null;
        }
    }

    public boolean isScramEnabled() {
        return scramEnabled;
    }

    public ScramConfig getScramConfig() {
        return scramConfig;
    }

    public DefaultScramPasswordVerifier getDefaultScramVerifier() {
        return scramVerifier;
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
