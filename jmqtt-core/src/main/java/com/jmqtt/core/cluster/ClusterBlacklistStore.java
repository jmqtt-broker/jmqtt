package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.store.ExpiredSessionCleanupService;
import com.jmqtt.core.netty.session.ClientDisconnectUtil;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheEntryEventSerializableFilter;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.configuration.CacheConfiguration;

import javax.cache.event.CacheEntryEvent;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 黑名单集群存储与判定引擎。
 *
 * <p>规则保存在 jmqtt-blacklist（PARTITIONED + backups=1 + QueryEntity SQL），
 * 每个节点通过 CQ 维护本地快照，判定过程零网络 I/O；
 * 规则变更叠加 Ignite Messaging 广播，并踢出已命中的在线会话。
 * CQ 回调只更新本地内存，绝不写缓存，避免自触发循环。
 */
@Slf4j
public final class ClusterBlacklistStore {

    public static final String BLACKLIST_CACHE_NAME = "jmqtt-blacklist";
    private static final String BLACKLIST_SQL_TABLE = "JMQTT_BLACKLIST";
    private static final String BLACKLIST_CHANGE_TOPIC = "jmqtt-blacklist-changes";

    private static volatile IgniteCache<String, BlacklistEntry> blacklistCache;
    private static volatile Map<String, List<BlacklistEntry>> snapshot = Collections.emptyMap();

    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);
    private static final Map<String, QueryCursor<javax.cache.Cache.Entry<String, BlacklistEntry>>> queryCursors =
            new ConcurrentHashMap<>();
    private static final java.util.Set<String> messageListenerNodes = ConcurrentHashMap.newKeySet();

    private ClusterBlacklistStore() {
    }

    public static void init(Ignite ignite) {
        if (!INITIALIZED.compareAndSet(false, true)) {
            return;
        }
        blacklistCache = ignite.getOrCreateCache(blacklistCacheConfig());
        rebuildSnapshot();
        registerCacheListener(ignite, blacklistCache);
        registerMessageListener(ignite);
        log.info("[ClusterBlacklistStore] initialized, entries in cache: {}", countEntries());
    }

    public static void close() {
        for (QueryCursor<javax.cache.Cache.Entry<String, BlacklistEntry>> cursor : queryCursors.values()) {
            try {
                cursor.close();
            } catch (Throwable t) {
                log.debug("[ClusterBlacklistStore] close CQ cursor failed", t);
            }
        }
        queryCursors.clear();
        messageListenerNodes.clear();
    }

    private static CacheConfiguration<String, BlacklistEntry> blacklistCacheConfig() {
        CacheConfiguration<String, BlacklistEntry> c = new CacheConfiguration<>(BLACKLIST_CACHE_NAME);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.WARM.getName());
        c.setRebalanceMode(CacheRebalanceMode.SYNC);

        LinkedHashMap<String, String> fields = new LinkedHashMap<>();
        fields.put("id", String.class.getName());
        fields.put("type", String.class.getName());
        fields.put("value", String.class.getName());
        fields.put("enabled", boolean.class.getName());
        fields.put("expireAt", long.class.getName());
        fields.put("reason", String.class.getName());
        fields.put("createdBy", String.class.getName());
        fields.put("updatedBy", String.class.getName());
        fields.put("createTime", long.class.getName());
        fields.put("updateTime", long.class.getName());
        QueryEntity qe = new QueryEntity(String.class.getName(), BlacklistEntry.class.getName());
        qe.setKeyFieldName("id");
        qe.setTableName(BLACKLIST_SQL_TABLE);
        qe.setFields(fields);
        List<QueryIndex> indexes = new ArrayList<>();
        indexes.add(new QueryIndex("type"));
        indexes.add(new QueryIndex("value"));
        indexes.add(new QueryIndex("expireAt"));
        qe.setIndexes(indexes);
        c.setQueryEntities(Collections.singletonList(qe));
        return c;
    }

    private static void registerCacheListener(Ignite ignite, IgniteCache<String, BlacklistEntry> cache) {
        ContinuousQuery<String, BlacklistEntry> q = new ContinuousQuery<>();
        q.setRemoteFilter((CacheEntryEventSerializableFilter<String, BlacklistEntry>) event ->
                event.getEventType() == javax.cache.event.EventType.CREATED
                        || event.getEventType() == javax.cache.event.EventType.UPDATED
                        || event.getEventType() == javax.cache.event.EventType.REMOVED);
        q.setLocalListener((Iterable<CacheEntryEvent<? extends String, ? extends BlacklistEntry>> events) -> {
            int count = 0;
            for (CacheEntryEvent<? extends String, ? extends BlacklistEntry> ignored : events) {
                count++;
            }
            if (count > 0) {
                rebuildSnapshot();
                log.debug("[ClusterBlacklistStore] CQ refreshed local snapshot after {} events", count);
            }
        });
        String nodeKey = nodeKey(ignite);
        try {
            queryCursors.put(nodeKey, cache.query(q));
        } catch (Exception e) {
            log.warn("[ClusterBlacklistStore] register CQ failed", e);
        }
    }

    private static void registerMessageListener(Ignite ignite) {
        String nodeKey = nodeKey(ignite);
        if (!messageListenerNodes.add(nodeKey)) {
            return;
        }
        try {
            ignite.message().localListen(BLACKLIST_CHANGE_TOPIC, (node, msg) -> {
                rebuildSnapshot();
                Thread.startVirtualThread(ClusterBlacklistStore::kickBlockedSessions);
                return true;
            });
        } catch (Exception e) {
            messageListenerNodes.remove(nodeKey);
            log.warn("[ClusterBlacklistStore] register messaging listener failed", e);
        }
    }

    private static String nodeKey(Ignite ignite) {
        try {
            return String.valueOf(ignite.cluster().localNode().consistentId());
        } catch (Exception e) {
            return "unknown";
        }
    }

    private static void rebuildSnapshot() {
        IgniteCache<String, BlacklistEntry> cache = blacklistCache;
        if (cache == null) {
            snapshot = Collections.emptyMap();
            return;
        }
        Map<String, List<BlacklistEntry>> next = new ConcurrentHashMap<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, BlacklistEntry>> cur = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, BlacklistEntry> e : cur) {
                BlacklistEntry entry = e.getValue();
                if (entry == null || !entry.isEnabled() || entry.getType() == null || entry.getValue() == null) {
                    continue;
                }
                next.computeIfAbsent(entry.getType(), k -> new ArrayList<>()).add(entry);
            }
        } catch (Exception e) {
            log.warn("[ClusterBlacklistStore] rebuild local snapshot failed", e);
            return;
        }
        snapshot = next;
    }

    /** 是否存在生效的封禁条目；读路径快路径 */
    public static boolean hasActiveEntries() {
        return !snapshot.isEmpty();
    }

    /**
     * 封禁判定：CLIENT_ID / USERNAME / IP 三类 OR 关系，任一启用的未过期规则命中即拒绝。
     *
     * @param remoteAddr 连接远端地址（可带端口或为 IPv6）
     * @param clientId   客户端ID
     * @param username   认证后的用户名（前置阶段可为 null）
     */
    public static boolean isBlocked(String remoteAddr, String clientId, String username) {
        Map<String, List<BlacklistEntry>> current = snapshot;
        if (current.isEmpty()) {
            return false;
        }
        long now = System.currentTimeMillis();
        if (hits(current.get(BlacklistEntry.TYPE_CLIENT_ID), clientId, null, now)) {
            return true;
        }
        if (hits(current.get(BlacklistEntry.TYPE_USERNAME), username, null, now)) {
            return true;
        }
        if (remoteAddr != null && !remoteAddr.isEmpty()) {
            String ip = IpMatcher.normalizeIp(remoteAddr);
            if (hits(current.get(BlacklistEntry.TYPE_IP), ip, ip, now)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hits(List<BlacklistEntry> entries, String exact, String ip, long now) {
        if (entries == null || entries.isEmpty()) {
            return false;
        }
        for (BlacklistEntry e : entries) {
            if (!e.isEnabled() || e.isExpired(now)) {
                continue;
            }
            if (ip != null) {
                if (IpMatcher.matches(e.getValue(), ip)) {
                    return true;
                }
            } else if (exact != null && exact.equals(e.getValue())) {
                return true;
            }
        }
        return false;
    }

    /** 校验规则字段，返回错误信息；null 表示合法 */
    public static String validate(BlacklistEntry entry) {
        if (entry == null) {
            return "规则不能为空";
        }
        String type = entry.getType();
        if (!BlacklistEntry.TYPE_CLIENT_ID.equals(type)
                && !BlacklistEntry.TYPE_USERNAME.equals(type)
                && !BlacklistEntry.TYPE_IP.equals(type)) {
            return "封禁类型必须为 CLIENT_ID、USERNAME 或 IP";
        }
        String value = entry.getValue() == null ? "" : entry.getValue().trim();
        if (value.isEmpty() || value.length() > 128) {
            return "封禁值长度需在 1 ~ 128 个字符之间";
        }
        if (BlacklistEntry.TYPE_IP.equals(type) && !IpMatcher.isValidSpec(value)) {
            return "IP 地址或 CIDR 网段格式不合法（如 192.168.1.1 或 192.168.1.0/24）";
        }
        if (entry.getExpireAt() < 0) {
            return "过期时间不能为负数";
        }
        if (entry.getReason() != null && entry.getReason().length() > 256) {
            return "封禁原因不能超过 256 个字符";
        }
        return null;
    }

    /** 写入规则并刷新本地快照，同时广播到其它节点并踢出命中规则的在线会话 */
    public static BlacklistEntry saveEntry(BlacklistEntry entry, boolean create, String operator) {
        String error = validate(entry);
        if (error != null) {
            throw new IllegalArgumentException(error);
        }
        if (blacklistCache == null) {
            throw new IllegalStateException("黑名单缓存未初始化");
        }
        long now = System.currentTimeMillis();
        BlacklistEntry toStore = new BlacklistEntry();
        toStore.setId(create ? UUID.randomUUID().toString() : entry.getId());
        toStore.setType(entry.getType());
        String value = entry.getValue().trim();
        if (BlacklistEntry.TYPE_IP.equals(entry.getType())) {
            value = IpMatcher.normalizeSpec(value);
        }
        toStore.setValue(value);
        toStore.setEnabled(entry.isEnabled());
        toStore.setExpireAt(entry.getExpireAt());
        toStore.setReason(entry.getReason() == null ? null : entry.getReason().trim());
        toStore.setUpdateTime(now);
        BlacklistEntry existing = create ? null : blacklistCache.get(toStore.getId());
        if (!create && existing == null) {
            return null;
        }
        toStore.setCreateTime(existing != null ? existing.getCreateTime() : now);
        toStore.setCreatedBy(existing != null ? existing.getCreatedBy() : operator);
        toStore.setUpdatedBy(operator);
        blacklistCache.put(toStore.getId(), toStore);
        onLocalChange();
        return toStore;
    }

    public static boolean deleteEntry(String id) {
        if (blacklistCache == null || id == null) {
            return false;
        }
        boolean removed = blacklistCache.remove(id);
        if (removed) {
            onLocalChange();
        }
        return removed;
    }

    public static BlacklistEntry setEnabled(String id, boolean enabled, String operator) {
        if (blacklistCache == null || id == null) {
            return null;
        }
        BlacklistEntry existing = blacklistCache.get(id);
        if (existing == null) {
            return null;
        }
        BlacklistEntry updated = new BlacklistEntry();
        updated.setId(existing.getId());
        updated.setType(existing.getType());
        updated.setValue(existing.getValue());
        updated.setEnabled(enabled);
        updated.setExpireAt(existing.getExpireAt());
        updated.setReason(existing.getReason());
        updated.setCreatedBy(existing.getCreatedBy());
        updated.setUpdatedBy(operator);
        updated.setCreateTime(existing.getCreateTime());
        updated.setUpdateTime(System.currentTimeMillis());
        blacklistCache.put(id, updated);
        onLocalChange();
        return updated;
    }

    private static void onLocalChange() {
        rebuildSnapshot();
        broadcastChange();
        Thread.startVirtualThread(ClusterBlacklistStore::kickBlockedSessions);
    }

    private static void broadcastChange() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }
        try {
            ignite.message(ignite.cluster().forRemotes()).send(BLACKLIST_CHANGE_TOPIC, "blacklist-changed");
        } catch (Exception e) {
            log.warn("[ClusterBlacklistStore] broadcast blacklist change failed, fallback to CQ", e);
        }
    }

    /** 踢出全部已命中封禁规则的在线会话（本节点直接断连，其它节点单播至 owner 节点） */
    public static void kickBlockedSessions() {
        if (!hasActiveEntries()) {
            return;
        }
        try {
            List<ClientSession> local = new ArrayList<>();
            ClientManager.forEach(session -> {
                if (session != null && session.getCtx() != null && session.getCtx().channel().isActive()) {
                    local.add(session);
                }
            });
            for (ClientSession session : local) {
                String remoteIp = com.jmqtt.core.netty.helper.ChannelHelper.getRemoteIp(session.getCtx().channel());
                if (isBlocked(remoteIp, session.getClientId(), session.getUsername())) {
                    log.info("[ClusterBlacklistStore] kick local blocked session, clientId={}, username={}",
                            session.getClientId(), session.getUsername());
                    ClientDisconnectUtil.disconnectLocal(session.getClientId());
                }
            }
            IgniteCache<String, SessionState> sessionCache = ClusterCacheRegistry.getSessionCache();
            String self = JmqttContext.currentNodeName();
            if (sessionCache != null) {
                try (QueryCursor<javax.cache.Cache.Entry<String, SessionState>> cur = sessionCache.query(new ScanQuery<>())) {
                    for (javax.cache.Cache.Entry<String, SessionState> e : cur) {
                        SessionState state = e.getValue();
                        if (state == null || state.getBrokerId() == null || state.getBrokerId().equals(self)) {
                            continue;
                        }
                        if (!SessionState.StateEnum.ONLINE.equals(state.getState())
                                || !ExpiredSessionCleanupService.isBrokerAlive(state.getBrokerId())) {
                            continue;
                        }
                        if (isBlocked(state.getAddress(), state.getClientId(), state.getUsername())) {
                            log.info("[ClusterBlacklistStore] kick remote blocked session, clientId={}, brokerId={}",
                                    state.getClientId(), state.getBrokerId());
                            ClientDisconnectUtil.disconnect(state.getClientId(), state.getBrokerId());
                        }
                    }
                }
            }
        } catch (Exception e) {
            log.warn("[ClusterBlacklistStore] kick blocked sessions failed", e);
        }
    }

    public static int countEntries() {
        if (blacklistCache == null) {
            return 0;
        }
        try {
            return queryCount("SELECT COUNT(*) FROM " + BLACKLIST_SQL_TABLE);
        } catch (Exception e) {
            log.debug("[ClusterBlacklistStore] count via SQL failed, fallback to size()", e);
            return blacklistCache.size();
        }
    }

    @Getter
    public static final class PageSlice {
        private final List<BlacklistEntry> items;
        private final int total;
        private final int page;
        private final int pageSize;

        public PageSlice(List<BlacklistEntry> items, int total, int page, int pageSize) {
            this.items = items;
            this.total = total;
            this.page = page;
            this.pageSize = pageSize;
        }
    }

    /**
     * 分页查询黑名单，支持 type、status（active/disabled/expired）、keyword 过滤，按创建时间倒序。
     */
    public static PageSlice findPage(int page, int pageSize, String keyword, String type, String status) {
        int safePage = Math.max(page, 1);
        int safeSize = Math.min(Math.max(pageSize, 1), 200);
        if (blacklistCache == null) {
            return new PageSlice(Collections.emptyList(), 0, safePage, safeSize);
        }
        String kw = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
        String pattern = kw.isEmpty() ? null : "%" + escapeLike(kw) + "%";
        List<Object> args = new ArrayList<>();
        StringBuilder where = new StringBuilder(" WHERE 1=1");
        if (type != null && !type.isEmpty()) {
            where.append(" AND type = ?");
            args.add(type);
        }
        if ("active".equals(status)) {
            where.append(" AND enabled = TRUE AND (expireAt = 0 OR expireAt > ?)");
            args.add(System.currentTimeMillis());
        } else if ("disabled".equals(status)) {
            where.append(" AND enabled = FALSE");
        } else if ("expired".equals(status)) {
            where.append(" AND expireAt > 0 AND expireAt <= ?");
            args.add(System.currentTimeMillis());
        }
        if (pattern != null) {
            where.append(" AND (LOWER(value) LIKE ? OR LOWER(reason) LIKE ?)");
            args.add(pattern);
            args.add(pattern);
        }
        String sql = "SELECT id FROM " + BLACKLIST_SQL_TABLE + where + " ORDER BY createTime DESC, id LIMIT ? OFFSET ?";
        String countSql = "SELECT COUNT(*) FROM " + BLACKLIST_SQL_TABLE + where;
        try {
            List<Object> pageArgs = new ArrayList<>(args);
            pageArgs.add(safeSize);
            pageArgs.add((safePage - 1) * safeSize);
            List<String> ids = queryIds(sql, pageArgs.toArray());
            int total = queryCount(countSql, args.toArray());
            List<BlacklistEntry> items = new ArrayList<>(ids.size());
            for (String id : ids) {
                BlacklistEntry entry = blacklistCache.get(id);
                if (entry != null) {
                    items.add(entry);
                }
            }
            return new PageSlice(items, total, safePage, safeSize);
        } catch (Exception e) {
            log.warn("[ClusterBlacklistStore] SQL findPage failed, fallback to local scan", e);
            return findPageByScan(safePage, safeSize, keyword, type, status);
        }
    }

    private static String escapeLike(String kw) {
        return kw.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    private static List<String> queryIds(String sql, Object... args) {
        List<String> ids = new ArrayList<>();
        try (QueryCursor<List<?>> cur = blacklistCache.query(new SqlFieldsQuery(sql).setArgs(args))) {
            for (List<?> row : cur) {
                if (!row.isEmpty() && row.get(0) instanceof String) {
                    ids.add((String) row.get(0));
                }
            }
        }
        return ids;
    }

    private static int queryCount(String sql, Object... args) {
        try (QueryCursor<List<?>> cur = blacklistCache.query(new SqlFieldsQuery(sql).setArgs(args))) {
            Iterator<List<?>> it = cur.iterator();
            if (it.hasNext()) {
                Object value = it.next().get(0);
                return value instanceof Number ? ((Number) value).intValue() : 0;
            }
        }
        return 0;
    }

    private static PageSlice findPageByScan(int page, int pageSize, String keyword, String type, String status) {
        String kw = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
        long now = System.currentTimeMillis();
        List<BlacklistEntry> all = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, BlacklistEntry>> cur = blacklistCache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, BlacklistEntry> e : cur) {
                BlacklistEntry r = e.getValue();
                if (r == null) continue;
                if (type != null && !type.isEmpty() && !type.equals(r.getType())) continue;
                if ("active".equals(status) && (!r.isEnabled() || r.isExpired(now))) continue;
                if ("disabled".equals(status) && r.isEnabled()) continue;
                if ("expired".equals(status) && !r.isExpired(now)) continue;
                if (!kw.isEmpty()) {
                    boolean hit = (r.getValue() != null && r.getValue().toLowerCase(Locale.ROOT).contains(kw))
                            || (r.getReason() != null && r.getReason().toLowerCase(Locale.ROOT).contains(kw));
                    if (!hit) continue;
                }
                all.add(r);
            }
        } catch (Exception e) {
            log.warn("[ClusterBlacklistStore] fallback scan failed", e);
            return new PageSlice(Collections.emptyList(), 0, page, pageSize);
        }
        all.sort(Comparator.comparingLong(BlacklistEntry::getCreateTime).reversed()
                .thenComparing(BlacklistEntry::getId, Comparator.nullsLast(String::compareTo)));
        int total = all.size();
        int from = Math.min((page - 1) * pageSize, total);
        int to = Math.min(from + pageSize, total);
        return new PageSlice(all.subList(from, to), total, page, pageSize);
    }
}
