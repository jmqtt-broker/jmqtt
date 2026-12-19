package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import com.jmqtt.core.mqtt.auth.scram.ScramServer;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheEntryEventSerializableFilter;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.configuration.CacheConfiguration;

import javax.cache.event.CacheEntryEvent;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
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
        /** Web 控制台登录用的 MD5（前端传 md5 明文，与 Hutool SecureUtil.md5 结果一致） */
        private String passwordMd5;
        /** 超级用户：仅 superuser 可管理用户 */
        private boolean superuser;

        public UserCredentials(String username, boolean enabled,
                               byte[] passwordHashSha1, byte[] passwordHashSha256, byte[] passwordHashSha512,
                               byte[] salt, int iterations, long updateTime, String remark, long createTime,
                               String passwordMd5, boolean superuser) {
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
            this.passwordMd5 = passwordMd5;
            this.superuser = superuser;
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

    /** 持有 CQ 游标引用，防止查询被 GC 释放导致监听失效 */
    private static volatile QueryCursor<javax.cache.Cache.Entry<String, UserCredentials>> userQueryCursor;

    /**
     * 有序用户名索引（username 升序，与 findAll 排序一致）。
     * userCache 是 REPLICATED，每个节点都有全量副本；维护一份仅含 key 的有序集合后，
     * 分页只需在索引上迭代跳过 offset（只处理字符串），再按 username 取当前页的完整对象，
     * 避免每次列表查询都全量扫描 + 反序列化 + 排序全部 UserCredentials。
     * 初始由 rebuildUsernameIndex() 全量装载，后续由 userCache CQ 事件和本地 CRUD 同步维护。
     */
    private static final ConcurrentSkipListSet<String> usernameIndex = new ConcurrentSkipListSet<>();

    public static void init(Ignite ignite) {
        if (!INITIALIZED.compareAndSet(false, true)) {
            return;
        }
        userCache = ignite.getOrCreateCache(userCacheConfig());
        registerUserCacheListener();
        rebuildUsernameIndex();
        log.info("[ClusterUserStore] initialized, users in cache: {}", userCache.size());
    }

    private static CacheConfiguration<String, UserCredentials> userCacheConfig() {
        CacheConfiguration<String, UserCredentials> c = new CacheConfiguration<>(USER_CACHE_NAME);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-warm");
        // SYNC：后加入节点 getOrCreateCache 返回时本地副本已同步完成，
        // 紧随其后的 rebuildUsernameIndex() 才能扫到全量用户，避免索引缺数据
        // （rebalance 补进来的存量数据不会触发 CQ 事件）。与订阅缓存保持一致。
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        return c;
    }

    /**
     * 用 Ignite ContinuousQuery 订阅 userCache 变更，替代原先只在本地 CRUD 方法里触发的 listener。
     * 每个节点都注册自己的 CQ，因此任意节点的用户变更都会投递到全部节点，
     * 解决"跨节点改密码后旧节点的 SCRAM 缓存不失效"的问题。
     * localListener 只做本地内存操作（清空 SCRAM 缓存、维护有序用户名索引），绝不写缓存，避免事件循环。
     */
    private static void registerUserCacheListener() {
        ContinuousQuery<String, UserCredentials> q = new ContinuousQuery<>();
        // 接收所有节点的 CREATED/UPDATED/REMOVED 事件，不排除本节点：
        // 本节点发起的变更也需要 evict 自己的 SCRAM 缓存。
        q.setRemoteFilter((CacheEntryEventSerializableFilter<String, UserCredentials>) event ->
                event.getEventType() == javax.cache.event.EventType.CREATED
                        || event.getEventType() == javax.cache.event.EventType.UPDATED
                        || event.getEventType() == javax.cache.event.EventType.REMOVED);
        q.setLocalListener((Iterable<CacheEntryEvent<? extends String, ? extends UserCredentials>> events) -> {
            int count = 0;
            for (CacheEntryEvent<? extends String, ? extends UserCredentials> ev : events) {
                String key = ev.getKey();
                if (key != null) {
                    javax.cache.event.EventType type = ev.getEventType();
                    if (type == javax.cache.event.EventType.REMOVED) {
                        usernameIndex.remove(key);
                    } else if (type == javax.cache.event.EventType.CREATED
                            || type == javax.cache.event.EventType.UPDATED) {
                        usernameIndex.add(key);
                    }
                }
                count++;
            }
            if (count > 0) {
                log.debug("[ClusterUserStore] user cache changed, events={}, evict SCRAM caches", count);
                notifyListeners();
            }
        });
        try {
            userQueryCursor = userCache.query(q);
        } catch (Throwable t) {
            log.warn("[ClusterUserStore] register user cache CQ failed", t);
        }
    }

    /** 启动时从缓存全量装载用户名索引；对每个 key 校验 containsKey，抵消 CQ 并发删除事件造成的 stale key */
    private static void rebuildUsernameIndex() {
        if (userCache == null) {
            return;
        }
        try (QueryCursor<javax.cache.Cache.Entry<String, UserCredentials>> cur = userCache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, UserCredentials> e : cur) {
                String key = e.getKey();
                if (key != null && userCache.containsKey(key)) {
                    usernameIndex.add(key);
                }
            }
            log.info("[ClusterUserStore] username index built, size={}", usernameIndex.size());
        } catch (Throwable t) {
            log.warn("[ClusterUserStore] rebuild username index failed", t);
        }
    }

    /** 关闭 CQ 游标，由 JmqttCluster.shutdown() 调用；shutdown 期间 Ignite 可能抛 AssertionError，用 Throwable 兜底 */
    public static void close() {
        QueryCursor<javax.cache.Cache.Entry<String, UserCredentials>> cursor = userQueryCursor;
        if (cursor != null) {
            try {
                cursor.close();
            } catch (Throwable t) {
                log.debug("[ClusterUserStore] close user cache CQ failed", t);
            }
            userQueryCursor = null;
        }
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

    private static String md5Hex(String s) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(s.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                sb.append(String.format("%02x", b & 0xff));
            }
            return sb.toString();
        } catch (Exception e) {
            throw new IllegalStateException("MD5 algorithm unavailable", e);
        }
    }

    public static UserCredentials get(String username) {
        if (userCache == null || username == null) return null;
        try {
            return userCache.get(username);
        } catch (Throwable t) {
            log.debug("[ClusterUserStore] get failed, username={}", username, t);
            return null;
        }
    }

    public static int size() {
        return userCache == null ? 0 : userCache.size();
    }

    public static boolean isEnabled(String username) {
        UserCredentials cred = get(username);
        return cred != null && cred.isEnabled();
    }

    /** Web 控制台登录校验：前端传 md5 明文，与存储的 passwordMd5 做常量时间比较 */
    public static boolean verifyPasswordMd5(String username, String passwordMd5) {
        if (userCache == null || username == null || passwordMd5 == null) return false;
        UserCredentials cred = get(username);
        if (cred == null || !cred.isEnabled() || cred.getPasswordMd5() == null) return false;
        return MessageDigest.isEqual(
                cred.getPasswordMd5().getBytes(StandardCharsets.UTF_8),
                passwordMd5.toLowerCase().getBytes(StandardCharsets.UTF_8));
    }

    /** 保留旧签名（MQTT SCRAM 用户），默认非超级用户 */
    public static boolean createUser(String username, String password, String remark) {
        return createUser(username, password, remark, false);
    }

    public static boolean createUser(String username, String password, String remark, boolean superuser) {
        if (userCache == null || username == null || password == null) return false;
        if (userCache.containsKey(username)) return false;
        UserCredentials cred = buildCredentials(username, password, remark, superuser, null);
        userCache.put(username, cred);
        // 本地同步索引，消除 CQ 事件异步投递的短暂窗口；CQ 事件会再幂等 add 一次
        usernameIndex.add(username);
        return true;
    }

    /**
     * 创建或覆盖用户（保留原 createTime）。用于 yml 默认账户每次启动强制覆盖：
     * 密码以 yml 为准、isSuperuser 强制为 true。
     */
    public static boolean upsertUser(String username, String password, String remark, boolean superuser) {
        if (userCache == null || username == null || password == null) return false;
        UserCredentials existing = get(username);
        Long createTime = existing != null ? existing.getCreateTime() : null;
        UserCredentials cred = buildCredentials(username, password, remark, superuser, createTime);
        userCache.put(username, cred);
        usernameIndex.add(username);
        return true;
    }

    private static UserCredentials buildCredentials(String username, String password, String remark,
                                                    boolean superuser, Long createTime) {
        byte[] salt = newSalt();
        byte[] pwBytes = password.getBytes(StandardCharsets.UTF_8);
        byte[] sha1 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_1, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha256 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_256, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha512 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_512, pwBytes, salt, DEFAULT_ITERATIONS);
        long now = System.currentTimeMillis();
        return new UserCredentials(username, true, sha1, sha256, sha512, salt, DEFAULT_ITERATIONS,
                now, remark, createTime == null ? now : createTime, md5Hex(password), superuser);
    }

    public static boolean updatePassword(String username, String newPassword) {
        if (userCache == null || username == null || newPassword == null) return false;
        UserCredentials existing = get(username);
        if (existing == null) return false;

        byte[] salt = newSalt();
        byte[] pwBytes = newPassword.getBytes(StandardCharsets.UTF_8);
        byte[] sha1 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_1, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha256 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_256, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha512 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_512, pwBytes, salt, DEFAULT_ITERATIONS);
        long now = System.currentTimeMillis();

        UserCredentials updated = new UserCredentials(
                existing.getUsername(), existing.isEnabled(),
                sha1, sha256, sha512, salt, DEFAULT_ITERATIONS, now,
                existing.getRemark(), existing.getCreateTime(), md5Hex(newPassword), existing.isSuperuser());
        userCache.put(username, updated);
        return true;
    }

    public static boolean setEnabled(String username, boolean enabled) {
        if (userCache == null || username == null) return false;
        UserCredentials existing = get(username);
        if (existing == null) return false;

        UserCredentials updated = new UserCredentials(
                existing.getUsername(), enabled,
                existing.getPasswordHashSha1(), existing.getPasswordHashSha256(), existing.getPasswordHashSha512(),
                existing.getSalt(), existing.getIterations(), System.currentTimeMillis(),
                existing.getRemark(), existing.getCreateTime(), existing.getPasswordMd5(), existing.isSuperuser());
        userCache.put(username, updated);
        return true;
    }

    public static boolean setSuperuser(String username, boolean superuser) {
        if (userCache == null || username == null) return false;
        UserCredentials existing = get(username);
        if (existing == null) return false;

        UserCredentials updated = new UserCredentials(
                existing.getUsername(), existing.isEnabled(),
                existing.getPasswordHashSha1(), existing.getPasswordHashSha256(), existing.getPasswordHashSha512(),
                existing.getSalt(), existing.getIterations(), System.currentTimeMillis(),
                existing.getRemark(), existing.getCreateTime(), existing.getPasswordMd5(), superuser);
        userCache.put(username, updated);
        return true;
    }

    public static boolean updateRemark(String username, String remark) {
        if (userCache == null || username == null) return false;
        UserCredentials existing = get(username);
        if (existing == null) return false;

        UserCredentials updated = new UserCredentials(
                existing.getUsername(), existing.isEnabled(),
                existing.getPasswordHashSha1(), existing.getPasswordHashSha256(), existing.getPasswordHashSha512(),
                existing.getSalt(), existing.getIterations(), System.currentTimeMillis(),
                remark, existing.getCreateTime(), existing.getPasswordMd5(), existing.isSuperuser());
        userCache.put(username, updated);
        return true;
    }

    public static boolean deleteUser(String username) {
        if (userCache == null || username == null) return false;
        boolean removed = userCache.remove(username);
        if (removed) {
            usernameIndex.remove(username);
        }
        return removed;
    }

    public static int countUsers() {
        return userCache == null ? 0 : userCache.size();
    }

    /**
     * 页码分页查询用户，按 username 升序（username 是缓存主键，排序稳定）。
     * 基于 usernameIndex 有序索引分页：迭代只处理字符串，仅对当前页的 username 取完整对象，
     * 不再调用 findAll() 全量扫描/反序列化/排序全部 UserCredentials。
     *
     * @param page     页码，从 1 开始
     * @param pageSize 每页条数
     * @param keyword  可选用户名关键字（忽略大小写包含匹配），为空则不过滤
     * @return 当前页数据 + 过滤后的总条数
     */
    public static PageSlice findPage(int page, int pageSize, String keyword) {
        int safePage = Math.max(page, 1);
        int safeSize = Math.max(pageSize, 1);
        if (userCache == null) {
            return new PageSlice(Collections.emptyList(), 0, safePage, safeSize);
        }
        String kw = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
        int offset = (safePage - 1) * safeSize;
        List<String> pageNames = new ArrayList<>(Math.min(safeSize, 64));
        int total;
        if (kw.isEmpty()) {
            total = usernameIndex.size();
            int idx = 0;
            for (String username : usernameIndex) {
                if (idx >= offset && pageNames.size() < safeSize) {
                    pageNames.add(username);
                }
                idx++;
                if (pageNames.size() >= safeSize) {
                    break;
                }
            }
        } else {
            int matched = 0;
            for (String username : usernameIndex) {
                if (username == null || !username.toLowerCase(Locale.ROOT).contains(kw)) {
                    continue;
                }
                if (matched >= offset && pageNames.size() < safeSize) {
                    pageNames.add(username);
                }
                matched++;
            }
            total = matched;
        }
        List<UserCredentials> items;
        if (pageNames.isEmpty()) {
            items = Collections.emptyList();
        } else {
            items = new ArrayList<>(pageNames.size());
            for (String username : pageNames) {
                UserCredentials cred = get(username);
                if (cred != null) {
                    items.add(cred);
                }
            }
        }
        return new PageSlice(items, total, safePage, safeSize);
    }

    /** 分页结果：当前页数据 + 过滤后总数，供控制台 Controller 组装分页响应 */
    @Getter
    public static final class PageSlice {
        private final List<UserCredentials> items;
        private final int total;
        private final int page;
        private final int pageSize;

        public PageSlice(List<UserCredentials> items, int total, int page, int pageSize) {
            this.items = items;
            this.total = total;
            this.page = page;
            this.pageSize = pageSize;
        }
    }
}
