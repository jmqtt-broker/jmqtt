package com.jmqtt.core.mqtt.auth.scram;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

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
        byte[] clientKey = ScramServer.computeClientKey(mechanism, saltedPassword);
        byte[] storedKey = ScramServer.computeStoredKey(mechanism, clientKey);
        byte[] serverKey = ScramServer.computeServerKey(mechanism, saltedPassword);
        credentialsCache.put(key(username, mechanism),
                new ScramCredentials(salt, iterations, saltedPassword, serverKey, storedKey));
    }

    public void registerUser(String username, ScramMechanism mechanism, byte[] salt, int iterations,
                             byte[] saltedPassword, byte[] serverKey, byte[] storedKey) {
        credentialsCache.put(key(username, mechanism),
                new ScramCredentials(salt, iterations, saltedPassword, serverKey, storedKey));
    }

    public void removeUser(String username, ScramMechanism mechanism) {
        credentialsCache.remove(key(username, mechanism));
    }

    @Override
    public ScramCredentials getCredentials(String username, ScramMechanism mechanism) {
        return credentialsCache.get(key(username, mechanism));
    }

    public ScramCredentials getCredentials(String username) {
        return credentialsCache.values().stream()
                .findFirst()
                .orElse(null);
    }

    public boolean hasUser(String username, ScramMechanism mechanism) {
        return credentialsCache.containsKey(key(username, mechanism));
    }
}
