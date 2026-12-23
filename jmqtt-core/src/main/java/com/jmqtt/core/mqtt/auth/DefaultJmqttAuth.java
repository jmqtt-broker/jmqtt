package com.jmqtt.core.mqtt.auth;

import com.jmqtt.core.cluster.ClusterAclStore;
import com.jmqtt.core.cluster.ClusterBlacklistStore;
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
            // yml 默认账户每次启动强制覆盖：密码以 yml 为准，且必须是超级用户。
            // 这样配置文件改密码后重启即生效；同时保证该账户始终是超管、不可被降级。
            ClusterUserStore.upsertUser(username, password, "config-default", true);
            log.info("[UserStore] Upserted default superuser '{}' from BrokerConfig", username);
        } catch (Exception e) {
            log.warn("[UserStore] Failed to upsert default user '{}': {}", username, e.getMessage());
        }
    }

    @Override
    public boolean blacklistVerify(String remoteAddr, String clientId) {
        return !ClusterBlacklistStore.isBlocked(remoteAddr, clientId, null);
    }

    @Override
    public boolean blacklistVerify(String remoteAddr, String clientId, String username) {
        return !ClusterBlacklistStore.isBlocked(remoteAddr, clientId, username);
    }

    @Override
    public boolean connectVerify(String clientId, String username) {
        return ClusterAclStore.isAllowedConnect(clientId, username);
    }

    @Override
    public boolean publishVerify(String clientId, String username, String topic) {
        return ClusterAclStore.isAllowedPublish(clientId, username, topic);
    }

    @Override
    public boolean subscribeVerify(String clientId, String username, String topicFilter) {
        return ClusterAclStore.isAllowedSubscribe(clientId, username, topicFilter);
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
