package com.jmqtt.core.mqtt.auth.scram;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class DefaultScramPasswordVerifier implements ScramPasswordVerifier {

    private final Map<String, ScramCredentials> credentialsCache = new ConcurrentHashMap<>();

    public DefaultScramPasswordVerifier() {
    }

    public void registerUser(String username, String password, ScramMechanism mechanism,
                             byte[] salt, int iterations) {
        byte[] pwBytes = password.getBytes(StandardCharsets.UTF_8);
        byte[] saltedPassword = ScramServer.computeSaltedPassword(mechanism, pwBytes, salt, iterations);
        byte[] clientKey = ScramServer.computeClientKey(mechanism, saltedPassword);
        byte[] storedKey = ScramServer.computeStoredKey(mechanism, clientKey);
        byte[] serverKey = ScramServer.computeServerKey(mechanism, saltedPassword);
        credentialsCache.put(username, new ScramCredentials(salt, iterations, saltedPassword, serverKey, storedKey));
    }

    public void registerUser(String username, byte[] salt, int iterations,
                             byte[] saltedPassword, byte[] serverKey, byte[] storedKey) {
        credentialsCache.put(username, new ScramCredentials(salt, iterations, saltedPassword, serverKey, storedKey));
    }

    public void removeUser(String username) {
        credentialsCache.remove(username);
    }

    @Override
    public ScramCredentials getCredentials(String username) {
        return credentialsCache.get(username);
    }

    public boolean hasUser(String username) {
        return credentialsCache.containsKey(username);
    }
}
