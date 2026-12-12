package com.jmqtt.core.cluster;

import cn.hutool.core.util.IdUtil;
import com.hazelcast.core.EntryAdapter;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.jmqtt.core.mqtt.auth.UserDao;
import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import com.jmqtt.core.mqtt.store.persist.DB;
import com.jmqtt.core.mqtt.store.persist.mapper.UserMapper;
import com.jmqtt.core.mqtt.store.persist.po.UserDO;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ClusterUserStore {

    public static final String USER_IMAP_NAME = "jmqtt-user";
    private static final String USER_SEED_LOCK = "jmqtt-user-seed-lock";
    private static final long USER_SEED_LOCK_LEASE_SECONDS = 60;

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

    private static volatile IMap<String, UserCredentials> userMap;

    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);

    private static final Set<Runnable> entryListeners = ConcurrentHashMap.newKeySet();

    public static synchronized void init(HazelcastInstance hz) {
        if (!INITIALIZED.compareAndSet(false, true)) {
            return;
        }
        userMap = hz.getMap(USER_IMAP_NAME);

        Thread.startVirtualThread(() -> {
            boolean seeded = seedFromDbIfEmpty(hz);
            if (!seeded) {
                pullFromImapToLocalDb();
            }
            userMap.addEntryListener(new UserEntryListener(), false);
            log.debug("[ClusterUserStore] EntryListener registered, users in IMap: {}", userMap.size());
        });
    }

    private static boolean seedFromDbIfEmpty(HazelcastInstance hz) {
        boolean locked = false;
        try {
            locked = userMap.tryLock(USER_SEED_LOCK, 5, TimeUnit.SECONDS, USER_SEED_LOCK_LEASE_SECONDS, TimeUnit.SECONDS);
            if (!locked) {
                log.info("[ClusterUserStore] Another node holds seed lock, skip local seed. IMap size: {}", userMap.size());
                return false;
            }
            if (!userMap.isEmpty()) {
                log.info("[ClusterUserStore] IMap already has {} entries, skip seed.", userMap.size());
                return false;
            }
            seedFromDb();
            return true;
        } catch (Exception e) {
            log.warn("[ClusterUserStore] Failed to acquire seed lock or seed DB", e);
            return false;
        } finally {
            if (locked) {
                try {
                    userMap.unlock(USER_SEED_LOCK);
                } catch (Exception ignored) {
                }
            }
        }
    }

    private static void seedFromDb() {
        if (userMap == null) return;
        long start = System.nanoTime();
        long dbCount = UserDao.countUsers();
        if (dbCount == 0) {
            log.info("[ClusterUserStore] No users in local DB, skip seed.");
            return;
        }
        final int batchSize = 100;
        long lastId = 0L;
        int totalSeeded = 0;
        int batchCount = 0;
        while (true) {
            List<UserDO> batch;
            try {
                batch = UserDao.findBatch(lastId, batchSize);
            } catch (Exception e) {
                log.warn("[ClusterUserStore] Failed to load users batch from DB (lastId={})", lastId, e);
                break;
            }
            if (batch == null || batch.isEmpty()) break;
            Map<String, UserCredentials> batchMap = new HashMap<>(batch.size());
            long maxId = lastId;
            for (UserDO u : batch) {
                batchMap.put(u.getUsername(), toCredentials(u));
                if (u.getId() != null && u.getId() > maxId) maxId = u.getId();
            }
            userMap.putAll(batchMap);
            totalSeeded += batch.size();
            batchCount++;
            lastId = maxId;
            if (batch.size() < batchSize) break;
        }
        long elapsed = (System.nanoTime() - start) / 1_000_000;
        log.debug("[ClusterUserStore] Seeded {} users ({} batches) from local DB to IMap in {}ms",
                totalSeeded, batchCount, elapsed);
    }

    private static void pullFromImapToLocalDb() {
        if (userMap == null) return;
        long start = System.nanoTime();
        int totalSynced = 0;
        int totalSkipped = 0;
        int total = 0;
        Iterator<Map.Entry<String, UserCredentials>> it = userMap.iterator(100);
        while (it.hasNext()) {
            total++;
            Map.Entry<String, UserCredentials> entry = it.next();
            if (syncCredentialToDb(entry.getKey(), entry.getValue())) {
                totalSynced++;
            } else {
                totalSkipped++;
            }
        }
        long elapsed = (System.nanoTime() - start) / 1_000_000;
        log.info("[ClusterUserStore] Pulled {} users from IMap to local DB: {} synced, {} skipped in {}ms",
                total, totalSynced, totalSkipped, elapsed);
    }

    public static void onUserChanged(String username) {
        UserDO user = UserDao.findByUsername(username);
        if (user == null) {
            if (userMap != null) userMap.remove(username);
        } else {
            if (userMap != null) userMap.put(username, toCredentials(user));
        }
    }

    public static void onUserDeleted(String username) {
        if (userMap != null) userMap.remove(username);
    }

    public static UserCredentials get(String username) {
        if (userMap == null || username == null) return null;
        return userMap.get(username);
    }

    public static int size() {
        return userMap == null ? 0 : userMap.size();
    }

    public static boolean isEnabled(String username) {
        UserCredentials cred = get(username);
        return cred != null && cred.isEnabled();
    }

    public static void addCredentialChangeListener(Runnable listener) {
        entryListeners.add(listener);
    }

    private static UserCredentials toCredentials(UserDO u) {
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

    private static boolean syncCredentialToDb(String username, UserCredentials cred) {
        if (username == null || cred == null) return false;
        try {
            UserDO existing = UserDao.findByUsername(username);
            if (existing != null
                    && existing.getUpdateTime() != null
                    && existing.getUpdateTime() >= cred.getUpdateTime()) {
                return false;
            }
            UserDO userDO = UserDO.builder()
                    .username(cred.getUsername())
                    .passwordHashSha1(cred.getPasswordHashSha1())
                    .passwordHashSha256(cred.getPasswordHashSha256())
                    .passwordHashSha512(cred.getPasswordHashSha512())
                    .salt(cred.getSalt())
                    .iterations(cred.getIterations())
                    .enabled(cred.isEnabled())
                    .updateTime(cred.getUpdateTime())
                    .createTime(existing != null ? existing.getCreateTime() : cred.getUpdateTime())
                    .remark(existing != null ? existing.getRemark() : null)
                    .build();
            if (existing == null) {
                userDO.setId(IdUtil.getSnowflakeNextId());
                DB.getInstance().execute(UserMapper.class, m -> m.insert(userDO));
            } else {
                userDO.setId(existing.getId());
                DB.getInstance().execute(UserMapper.class, m -> m.updateById(userDO));
            }
            return true;
        } catch (Exception e) {
            log.warn("[ClusterUserStore] Failed to sync user to local DB: {}", username, e);
            return false;
        }
    }

    static class UserEntryListener extends EntryAdapter<String, UserCredentials> {

        @Override
        public void entryAdded(EntryEvent<String, UserCredentials> event) {
            handleEvent(event);
        }

        @Override
        public void entryUpdated(EntryEvent<String, UserCredentials> event) {
            handleEvent(event);
        }

        @Override
        public void entryRemoved(EntryEvent<String, UserCredentials> event) {
            String username = event.getKey();
            if (username == null) return;
            try {
                UserDao.deleteUser(username);
                log.info("[ClusterUserStore] Synced user delete to local DB: {}", username);
                notifyListeners();
            } catch (Exception e) {
                log.warn("[ClusterUserStore] Failed to sync user delete to local DB: {}", username, e);
            }
        }

        private void handleEvent(EntryEvent<String, UserCredentials> event) {
            String username = event.getKey();
            UserCredentials cred = event.getValue();
            if (syncCredentialToDb(username, cred)) {
                log.info("[ClusterUserStore] Synced user from IMap to local DB: {}", username);
                notifyListeners();
            }
        }

        private void notifyListeners() {
            for (Runnable l : entryListeners) {
                try {
                    l.run();
                } catch (Throwable t) {
                    log.warn("[ClusterUserStore] Listener callback failed", t);
                }
            }
        }
    }
}
