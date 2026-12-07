package com.jmqtt.core.mqtt.auth.scram;

import lombok.extern.slf4j.Slf4j;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

@Slf4j
public class ScramServer {

    private static final byte[] CLIENT_KEY = "Client Key".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SERVER_KEY = "Server Key".getBytes(StandardCharsets.US_ASCII);

    private final ScramMechanism mechanism;
    private final SecureRandom secureRandom;

    public ScramServer(ScramMechanism mechanism) {
        this.mechanism = mechanism;
        this.secureRandom = new SecureRandom();
    }

    public ScramMechanism getMechanism() {
        return mechanism;
    }

    public String generateNonce(int length) {
        byte[] bytes = new byte[length];
        secureRandom.nextBytes(bytes);
        return Base64.getEncoder().withoutPadding().encodeToString(bytes);
    }

    public ScramState parseClientFirstMessage(String clientFirstMessageRaw) {
        log.debug("[SCRAM] parseClientFirstMessage raw='{}'", clientFirstMessageRaw);
        int firstComma = clientFirstMessageRaw.indexOf(',');
        if (firstComma < 0) {
            throw new IllegalArgumentException("invalid client first message: no comma");
        }
        int secondComma = clientFirstMessageRaw.indexOf(',', firstComma + 1);
        if (secondComma < 0) {
            throw new IllegalArgumentException("invalid client first message: only one comma");
        }
        String gs2Header = clientFirstMessageRaw.substring(0, secondComma + 1);
        String bare = clientFirstMessageRaw.substring(secondComma + 1);
        log.debug("[SCRAM] gs2Header='{}' bare='{}'", gs2Header, bare);

        Map<String, String> kv = parseKv(bare);
        String n = kv.get("n");
        String r = kv.get("r");
        log.debug("[SCRAM] parsed username='{}' clientNonce='{}'", n, r);
        if (r == null) {
            throw new IllegalArgumentException("missing r= in client first message");
        }

        ScramState state = ScramState.builder()
                .mechanism(this.mechanism)
                .gs2Header(gs2Header)
                .username(n)
                .clientNonce(r)
                .clientFirstMessageBare(bare)
                .clientFirstMessageRaw(clientFirstMessageRaw)
                .startTime(System.currentTimeMillis())
                .attempts(0)
                .phase(ScramState.Phase.EXPECT_CLIENT_PROOF)
                .build();
        return state;
    }

    public String handleClientFirst(ScramState state, ScramPasswordVerifier.ScramCredentials credentials) {
        String serverNonce = generateNonce(24);
        state.setServerNonce(serverNonce);
        String combinedNonce = state.getClientNonce() + serverNonce;
        state.setSalt(credentials.salt());
        state.setIterations(credentials.iterations());

        log.debug("[SCRAM] handleClientFirst username='{}' iterations={}",
                state.getUsername(), credentials.iterations());

        String serverFirstMessage = buildServerFirstMessage(combinedNonce, credentials.salt(), credentials.iterations());
        state.setServerFirstMessage(serverFirstMessage);
        log.debug("[SCRAM] serverFirstMessage='{}'", serverFirstMessage);
        return serverFirstMessage;
    }

    private String buildServerFirstMessage(String combinedNonce, byte[] salt, int iterations) {
        StringBuilder sb = new StringBuilder();
        sb.append("r=").append(combinedNonce);
        sb.append(",s=").append(Base64.getEncoder().encodeToString(salt));
        sb.append(",i=").append(iterations);
        return sb.toString();
    }

    public String handleClientProof(ScramState state, String clientProofRaw,
                                     ScramPasswordVerifier verifier) {
        log.debug("[SCRAM] handleClientProof raw='{}'", clientProofRaw);
        Map<String, String> kv = parseKv(clientProofRaw);
        String c = kv.get("c");
        String r = kv.get("r");
        String p = kv.get("p");
        if (c == null || r == null || p == null) {
            throw new IllegalArgumentException("invalid client proof: missing required fields");
        }

        String combinedNonce = state.getClientNonce() + state.getServerNonce();
        if (!combinedNonce.equals(r)) {
            log.warn("[SCRAM] combined nonce mismatch, expected='{}' got='{}'", combinedNonce, r);
            throw new IllegalArgumentException("combined nonce mismatch");
        }

        ScramPasswordVerifier.ScramCredentials credentials;
        if (verifier != null) {
            credentials = verifier.getCredentials(state.getUsername(), this.mechanism);
        } else {
            throw new IllegalArgumentException("no verifier");
        }
        if (credentials == null) {
            throw new IllegalArgumentException("user not found: " + state.getUsername());
        }

        String clientFirstMessageBare = state.getClientFirstMessageBare();
        String serverFirstMessage = state.getServerFirstMessage();
        String clientProofWithoutP = clientProofRaw.replaceFirst(",p=[^,]*$", "");
        String authMessage = clientFirstMessageBare + "," + serverFirstMessage + "," + clientProofWithoutP;

        log.debug("[SCRAM] authMessage='{}'", authMessage);

        byte[] clientSig = hmac(credentials.storedKey(), authMessage.getBytes(StandardCharsets.UTF_8));
        byte[] clientProvided = Base64.getDecoder().decode(p);
        byte[] serverStoredKey = xor(clientProvided, clientSig);
        byte[] reComputedStoredKey = hash(serverStoredKey);
        byte[] expectedStoredKey = credentials.storedKey();

        if (!constantTimeEquals(reComputedStoredKey, expectedStoredKey)) {
            log.warn("[SCRAM] client verification failed, username='{}'", state.getUsername());
            throw new IllegalArgumentException("client verification failed");
        }

        byte[] serverSig = hmac(credentials.serverKey(), authMessage.getBytes(StandardCharsets.UTF_8));
        state.markAuthenticated();

        return "v=" + Base64.getEncoder().encodeToString(serverSig);
    }

    private byte[] hmac(byte[] key, byte[] data) {
        try {
            String algorithm = "Hmac" + mechanism.getJavaAlgorithm().replace("-", "");
            Mac mac = Mac.getInstance(algorithm);
            mac.init(new SecretKeySpec(key, algorithm));
            return mac.doFinal(data);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private byte[] hash(byte[] data) {
        return mechanism.hash(data);
    }

    private byte[] xor(byte[] a, byte[] b) {
        if (a.length != b.length) {
            throw new IllegalArgumentException("length mismatch");
        }
        byte[] result = new byte[a.length];
        for (int i = 0; i < a.length; i++) {
            result[i] = (byte) (a[i] ^ b[i]);
        }
        return result;
    }

    private boolean constantTimeEquals(byte[] a, byte[] b) {
        if (a.length != b.length) {
            return false;
        }
        int diff = 0;
        for (int i = 0; i < a.length; i++) {
            diff |= a[i] ^ b[i];
        }
        return diff == 0;
    }

    public static Map<String, String> parseKv(String data) {
        Map<String, String> map = new HashMap<>();
        if (data == null || data.isEmpty()) {
            return map;
        }
        for (String part : data.split(",")) {
            int eq = part.indexOf('=');
            if (eq > 0) {
                String key = part.substring(0, eq);
                String value = part.substring(eq + 1);
                map.put(key, value);
            }
        }
        return map;
    }

    public static byte[] computeSaltedPassword(ScramMechanism mechanism, byte[] password,
                                                byte[] salt, int iterations) {
        try {
            String algorithm = "PBKDF2WithHmac" + mechanism.getJavaAlgorithm().replace("-", "");
            javax.crypto.SecretKeyFactory factory = javax.crypto.SecretKeyFactory.getInstance(algorithm);
            javax.crypto.spec.PBEKeySpec spec = new javax.crypto.spec.PBEKeySpec(
                    new String(password, StandardCharsets.UTF_8).toCharArray(), salt,
                    iterations, mechanism.hash(new byte[0]).length * 8);
            return factory.generateSecret(spec).getEncoded();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static byte[] computeClientKey(ScramMechanism mechanism, byte[] saltedPassword) {
        try {
            String alg = "Hmac" + mechanism.getJavaAlgorithm().replace("-", "");
            Mac mac = Mac.getInstance(alg);
            mac.init(new SecretKeySpec(saltedPassword, alg));
            return mac.doFinal(CLIENT_KEY);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static byte[] computeStoredKey(ScramMechanism mechanism, byte[] clientKey) {
        return mechanism.hash(clientKey);
    }

    public static byte[] computeServerKey(ScramMechanism mechanism, byte[] saltedPassword) {
        try {
            String alg = "Hmac" + mechanism.getJavaAlgorithm().replace("-", "");
            Mac mac = Mac.getInstance(alg);
            mac.init(new SecretKeySpec(saltedPassword, alg));
            return mac.doFinal(SERVER_KEY);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
