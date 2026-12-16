package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import com.jmqtt.core.mqtt.auth.scram.ScramServer;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.configuration.CacheConfiguration;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ClusterUserStore {

    public static final String USER_CACHE_NAME = "jmqtt-user";

    public static final int DEFAULT_SALT_LEN = 16;
    public static final int DEFAULT_ITERATIONS = 4096;

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    @NoArgsConstructor
    @Getter
    public static class UserCredentials {
        private String username;
        private boolean enabled;
        private byte[] passwordHashSha1;
        private byte[] passwordHashSha256;
        private byte[] passwordHashSha512;
        private byte[] salt;
        private int iterations;
        private long updateTime;
        private String remark;
        private long createTime;

        public UserCredentials(String username, boolean enabled,
                               byte[] passwordHashSha1, byte[] passwordHashSha256, byte[] passwordHashSha512,
                               byte[] salt, int iterations, long updateTime, String remark, long createTime) {
            this.username = username;
            this.enabled = enabled;
            this.passwordHashSha1 = passwordHashSha1;
            this.passwordHashSha256 = passwordHashSha256;
            this.passwordHashSha512 = passwordHashSha512;
            this.salt = salt;
            this.iterations = iterations;
            this.updateTime = updateTime;
            this.remark = remark;
            this.createTime = createTime;
        }

        public byte[] getSaltedPasswordFor(ScramMechanism mechanism) {
            if (mechanism == null) return null;
            switch (mechanism) {
                case SCRAM_SHA_1:   return passwordHashSha1;
                case SCRAM_SHA_256: return passwordHashSha256;
                case SCRAM_SHA_512: return passwordHashSha512;
                default: return null;
            }
        }
    }

    private static volatile IgniteCache<String, UserCredentials> userCache;

    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);

    private static final Set<Runnable> entryListeners = ConcurrentHashMap.newKeySet();

    public static synchronized void init(Ignite ignite) {
        if (!INITIALIZED.compareAndSet(false, true)) {
            return;
        }
        userCache = ignite.getOrCreateCache(userCacheConfig());
        log.info("[ClusterUserStore] initialized, users in cache: {}", userCache.size());
    }

    private static CacheConfiguration<String, UserCredentials> userCacheConfig() {
        CacheConfiguration<String, UserCredentials> c = new CacheConfiguration<>(USER_CACHE_NAME);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        return c;
    }

    private static void notifyListeners() {
        for (Runnable l : entryListeners) {
            try {
                l.run();
            } catch (Throwable t) {
                log.warn("[ClusterUserStore] Listener callback failed", t);
            }
        }
    }

    public static void addCredentialChangeListener(Runnable listener) {
        entryListeners.add(listener);
    }

    public static byte[] newSalt() {
        byte[] salt = new byte[DEFAULT_SALT_LEN];
        SECURE_RANDOM.nextBytes(salt);
        return salt;
    }

    public static byte[] computeSaltedPassword(ScramMechanism mechanism, String password, byte[] salt, int iterations) {
        return ScramServer.computeSaltedPassword(mechanism, password.getBytes(StandardCharsets.UTF_8), salt, iterations);
    }

    public static boolean verifyPasswordRaw(String rawPassword, byte[] salt, int iterations, byte[] expectedSha256) {
        if (rawPassword == null || salt == null || expectedSha256 == null) {
            return false;
        }
        byte[] computed = computeSaltedPassword(ScramMechanism.SCRAM_SHA_256, rawPassword, salt, iterations);
        return constantTimeEquals(expectedSha256, computed);
    }

    private static boolean constantTimeEquals(byte[] a, byte[] b) {
        if (a.length != b.length) return false;
        int diff = 0;
        for (int i = 0; i < a.length; i++) {
            diff |= a[i] ^ b[i];
        }
        return diff == 0;
    }

    public static UserCredentials get(String username) {
        if (userCache == null || username == null) return null;
        return userCache.get(username);
    }

    public static int size() {
        return userCache == null ? 0 : userCache.size();
    }

    public static boolean isEnabled(String username) {
        UserCredentials cred = get(username);
        return cred != null && cred.isEnabled();
    }

    public static boolean createUser(String username, String password, String remark) {
        if (userCache == null || username == null || password == null) return false;
        if (userCache.containsKey(username)) return false;

        byte[] salt = newSalt();
        byte[] pwBytes = password.getBytes(StandardCharsets.UTF_8);
        byte[] sha1 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_1, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha256 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_256, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha512 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_512, pwBytes, salt, DEFAULT_ITERATIONS);
        long now = System.currentTimeMillis();

        UserCredentials cred = new UserCredentials(
                username, true, sha1, sha256, sha512, salt, DEFAULT_ITERATIONS, now, remark, now
        );
        userCache.put(username, cred);
        notifyListeners();
        return true;
    }

    public static boolean updatePassword(String username, String newPassword) {
        if (userCache == null || username == null || newPassword == null) return false;
        UserCredentials existing = userCache.get(username);
        if (existing == null) return false;

        byte[] salt = newSalt();
        byte[] pwBytes = newPassword.getBytes(StandardCharsets.UTF_8);
        byte[] sha1 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_1, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha256 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_256, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha512 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_512, pwBytes, salt, DEFAULT_ITERATIONS);
        long now = System.currentTimeMillis();

        UserCredentials updated = new UserCredentials(
                existing.getUsername(), existing.isEnabled(),
                sha1, sha256, sha512,
                salt, DEFAULT_ITERATIONS, now, existing.getRemark(), existing.getCreateTime()
        );
        userCache.put(username, updated);
        notifyListeners();
        return true;
    }

    public static boolean setEnabled(String username, boolean enabled) {
        if (userCache == null || username == null) return false;
        UserCredentials existing = userCache.get(username);
        if (existing == null) return false;

        UserCredentials updated = new UserCredentials(
                existing.getUsername(), enabled,
                existing.getPasswordHashSha1(), existing.getPasswordHashSha256(), existing.getPasswordHashSha512(),
                existing.getSalt(), existing.getIterations(),
                System.currentTimeMillis(), existing.getRemark(), existing.getCreateTime()
        );
        userCache.put(username, updated);
        notifyListeners();
        return true;
    }

    public static boolean deleteUser(String username) {
        if (userCache == null || username == null) return false;
        boolean removed = userCache.remove(username);
        if (removed) {
            notifyListeners();
        }
        return removed;
    }

    public static int countUsers() {
        return userCache == null ? 0 : userCache.size();
    }

    public static List<UserCredentials> findBatch(String lastId, int limit) {
        if (userCache == null) return Collections.emptyList();
        List<UserCredentials> result = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, UserCredentials>> cur = userCache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, UserCredentials> e : cur) {
                UserCredentials cred = e.getValue();
                if (cred != null) {
                    result.add(cred);
                    if (result.size() >= limit) break;
                }
            }
        } catch (Exception ex) {
            log.warn("findBatch failed", ex);
        }
        return result;
    }
}
