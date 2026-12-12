package com.jmqtt.core.mqtt.auth;

import com.jmqtt.core.cluster.ClusterUserStore;
import com.jmqtt.core.mqtt.auth.scram.DefaultScramPasswordVerifier;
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
    private final BrokerConfig brokerConfig;

    public DefaultJmqttAuth(BrokerConfig brokerConfig) {
        this.brokerConfig = brokerConfig;
        this.scramConfig = brokerConfig.getScram();
        this.scramVerifier = new DefaultScramPasswordVerifier();
    }

    @Override
    public void onClusterReady() {
        seedDefaultUser();
        ClusterUserStore.addCredentialChangeListener(() -> {
            scramVerifier.evictUser(null);
            log.debug("SCRAM cache evicted after user store change");
        });
    }

    private void seedDefaultUser() {
        if (brokerConfig.getUser() == null) return;
        String username = brokerConfig.getUser();
        String password = brokerConfig.getPassword();

        try {
            if (UserDao.findByUsername(username) == null) {
                UserDao.createUser(username, password, "config-default");
                log.debug("[UserStore] Seeded default user '{}' from BrokerConfig to local DB", username);
            }
            ClusterUserStore.onUserChanged(username);
            log.debug("[UserStore] Synced default user '{}' to cluster userMap", username);
        } catch (Exception e) {
            log.warn("[UserStore] Failed to seed default user '{}': {}", username, e.getMessage());
        }
    }

    @Override
    public List<String> supportedEnhancedAuthMethods() {
        if (scramConfig != null) {
            return scramConfig.getSupportedMechanisms();
        }
        return List.of();
    }

    @Override
    public ScramPasswordVerifier getScramVerifier() {
        return scramVerifier;
    }
}
