package com.jmqtt.core.mqtt.auth.scram;

import com.jmqtt.core.cluster.ClusterUserStore;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
public class DefaultScramPasswordVerifier implements ScramPasswordVerifier {

    private final Map<String, ScramCredentials> credentialsCache = new ConcurrentHashMap<>();

    private static String key(String username, ScramMechanism mechanism) {
        return username + "|" + mechanism.getName();
    }

    public DefaultScramPasswordVerifier() {
    }

    public void registerUser(String username, String password, ScramMechanism mechanism,
                             byte[] salt, int iterations) {
        byte[] pwBytes = password.getBytes(StandardCharsets.UTF_8);
        byte[] saltedPassword = ScramServer.computeSaltedPassword(mechanism, pwBytes, salt, iterations);
        cacheCredentials(username, mechanism, salt, iterations, saltedPassword);
    }

    public void registerUser(String username, ScramMechanism mechanism, byte[] salt, int iterations,
                             byte[] saltedPassword, byte[] serverKey, byte[] storedKey) {
        credentialsCache.put(key(username, mechanism),
                new ScramCredentials(salt, iterations, saltedPassword, serverKey, storedKey));
    }

    private void cacheCredentials(String username, ScramMechanism mechanism,
                                   byte[] salt, int iterations, byte[] saltedPassword) {
        byte[] clientKey = ScramServer.computeClientKey(mechanism, saltedPassword);
        byte[] storedKey = ScramServer.computeStoredKey(mechanism, clientKey);
        byte[] serverKey = ScramServer.computeServerKey(mechanism, saltedPassword);
        credentialsCache.put(key(username, mechanism),
                new ScramCredentials(salt, iterations, saltedPassword, serverKey, storedKey));
    }

    public void removeUser(String username, ScramMechanism mechanism) {
        credentialsCache.remove(key(username, mechanism));
    }

    public void evictUser(String username) {
        if (username == null) {
            credentialsCache.clear();
            return;
        }
        for (ScramMechanism m : ScramMechanism.values()) {
            credentialsCache.remove(key(username, m));
        }
    }

    @Override
    public ScramCredentials getCredentials(String username, ScramMechanism mechanism) {
        ScramCredentials cached = credentialsCache.get(key(username, mechanism));
        if (cached != null) return cached;

        ClusterUserStore.UserCredentials cred = ClusterUserStore.get(username);
        if (cred != null) {
            byte[] saltedPassword = cred.getSaltedPasswordFor(mechanism);
            if (cred.isEnabled() && saltedPassword != null) {
                cacheCredentials(username, mechanism, cred.getSalt(), cred.getIterations(), saltedPassword);
                return credentialsCache.get(key(username, mechanism));
            }
        }

        return null;
    }

    public boolean hasUser(String username, ScramMechanism mechanism) {
        if (credentialsCache.containsKey(key(username, mechanism))) return true;
        ClusterUserStore.UserCredentials cred = ClusterUserStore.get(username);
        return cred != null && cred.isEnabled();
    }
}
