package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.auth.UserDao;
import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.cache.CacheMode;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ClusterUserStore {

    public static final String USER_CACHE_NAME = "jmqtt-user";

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

        public UserCredentials(String username, boolean enabled,
                               byte[] passwordHashSha1, byte[] passwordHashSha256, byte[] passwordHashSha512,
                               byte[] salt, int iterations, long updateTime) {
            this.username = username;
            this.enabled = enabled;
            this.passwordHashSha1 = passwordHashSha1;
            this.passwordHashSha256 = passwordHashSha256;
            this.passwordHashSha512 = passwordHashSha512;
            this.salt = salt;
            this.iterations = iterations;
            this.updateTime = updateTime;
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

    public static void onUserChanged(String username) {
        var user = UserDao.findByUsername(username);
        if (user == null) {
            if (userCache != null) userCache.remove(username);
        } else {
            if (userCache != null) userCache.put(username, toCredentials(user));
        }
        notifyListeners();
    }

    public static void onUserDeleted(String username) {
        if (userCache != null) userCache.remove(username);
        notifyListeners();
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

    public static void addCredentialChangeListener(Runnable listener) {
        entryListeners.add(listener);
    }

    private static UserCredentials toCredentials(com.jmqtt.core.mqtt.store.persist.po.UserDO u) {
        return new UserCredentials(
                u.getUsername(),
                Boolean.TRUE.equals(u.getEnabled()),
                u.getPasswordHashSha1(),
                u.getPasswordHashSha256(),
                u.getPasswordHashSha512(),
                u.getSalt(),
                u.getIterations() != null ? u.getIterations() : UserDao.DEFAULT_ITERATIONS,
                u.getUpdateTime() != null ? u.getUpdateTime() : 0L
        );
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
}
