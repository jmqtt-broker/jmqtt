package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.helper.TopicFilterUtil;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.model.Subscription;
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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * ACL 规则集群存储与判定引擎。
 *
 * <p>规则保存在 jmqtt-acl（PARTITIONED + backups=1 + QueryEntity SQL），
 * 每个节点通过 CQ 维护本地规则快照，判定过程零网络 I/O；
 * 规则变更通过 Ignite Messaging 广播，触发本地快照刷新与越权订阅回收。
 * CQ 回调只更新本地内存，绝不写缓存，避免自触发循环。
 */
@Slf4j
public final class ClusterAclStore {

    public static final String ACL_CACHE_NAME = "jmqtt-acl";
    private static final String ACL_SQL_TABLE = "JMQTT_ACL";
    private static final String ACL_CHANGE_TOPIC = "jmqtt-acl-changes";

    private static volatile IgniteCache<String, AclRule> aclCache;
    private static volatile Map<String, List<AclRule>> snapshot = Collections.emptyMap();
    private static volatile boolean hasSubscribeRules = false;

    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);
    private static final Map<String, QueryCursor<javax.cache.Cache.Entry<String, AclRule>>> queryCursors =
            new ConcurrentHashMap<>();
    private static final Set<String> messageListenerNodes = ConcurrentHashMap.newKeySet();

    private ClusterAclStore() {
    }

    public static void init(Ignite ignite) {
        if (!INITIALIZED.compareAndSet(false, true)) {
            return;
        }
        aclCache = ignite.getOrCreateCache(aclCacheConfig());
        rebuildSnapshot();
        registerCacheListener(ignite, aclCache);
        registerMessageListener(ignite);
        log.info("[ClusterAclStore] initialized, rules in cache: {}", countRules());
    }

    public static void close() {
        for (QueryCursor<javax.cache.Cache.Entry<String, AclRule>> cursor : queryCursors.values()) {
            try {
                cursor.close();
            } catch (Throwable t) {
                log.debug("[ClusterAclStore] close CQ cursor failed", t);
            }
        }
        queryCursors.clear();
        messageListenerNodes.clear();
    }

    private static CacheConfiguration<String, AclRule> aclCacheConfig() {
        CacheConfiguration<String, AclRule> c = new CacheConfiguration<>(ACL_CACHE_NAME);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.WARM.getName());
        c.setRebalanceMode(CacheRebalanceMode.SYNC);

        LinkedHashMap<String, String> fields = new LinkedHashMap<>();
        fields.put("id", String.class.getName());
        fields.put("principalType", String.class.getName());
        fields.put("principal", String.class.getName());
        fields.put("action", String.class.getName());
        fields.put("topicFilter", String.class.getName());
        fields.put("effect", String.class.getName());
        fields.put("priority", int.class.getName());
        fields.put("enabled", boolean.class.getName());
        fields.put("remark", String.class.getName());
        fields.put("createTime", long.class.getName());
        fields.put("updateTime", long.class.getName());
        QueryEntity qe = new QueryEntity(String.class.getName(), AclRule.class.getName());
        qe.setKeyFieldName("id");
        qe.setTableName(ACL_SQL_TABLE);
        qe.setFields(fields);
        List<QueryIndex> indexes = new ArrayList<>();
        indexes.add(new QueryIndex("principalType"));
        indexes.add(new QueryIndex("principal"));
        indexes.add(new QueryIndex("action"));
        qe.setIndexes(indexes);
        c.setQueryEntities(Collections.singletonList(qe));
        return c;
    }

    private static void registerCacheListener(Ignite ignite, IgniteCache<String, AclRule> cache) {
        ContinuousQuery<String, AclRule> q = new ContinuousQuery<>();
        q.setRemoteFilter((CacheEntryEventSerializableFilter<String, AclRule>) event ->
                event.getEventType() == javax.cache.event.EventType.CREATED
                        || event.getEventType() == javax.cache.event.EventType.UPDATED
                        || event.getEventType() == javax.cache.event.EventType.REMOVED);
        q.setLocalListener((Iterable<CacheEntryEvent<? extends String, ? extends AclRule>> events) -> {
            int count = 0;
            for (CacheEntryEvent<? extends String, ? extends AclRule> ignored : events) {
                count++;
            }
            if (count > 0) {
                rebuildSnapshot();
                log.debug("[ClusterAclStore] CQ refreshed local snapshot after {} events", count);
            }
        });
        String nodeKey = nodeKey(ignite);
        try {
            queryCursors.put(nodeKey, cache.query(q));
        } catch (Exception e) {
            log.warn("[ClusterAclStore] register CQ failed", e);
        }
    }

    private static void registerMessageListener(Ignite ignite) {
        String nodeKey = nodeKey(ignite);
        if (!messageListenerNodes.add(nodeKey)) {
            return;
        }
        try {
            ignite.message().localListen(ACL_CHANGE_TOPIC, (node, msg) -> {
                rebuildSnapshot();
                // 订阅缓存写入不能发生在 Ignite 消息回调线程，异步执行越权订阅回收
                Thread.startVirtualThread(ClusterAclStore::revokeDeniedSubscriptions);
                return true;
            });
        } catch (Exception e) {
            messageListenerNodes.remove(nodeKey);
            log.warn("[ClusterAclStore] register messaging listener failed", e);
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
        IgniteCache<String, AclRule> cache = aclCache;
        if (cache == null) {
            snapshot = Collections.emptyMap();
            hasSubscribeRules = false;
            return;
        }
        Map<String, List<AclRule>> next = new ConcurrentHashMap<>();
        boolean subscribeRules = false;
        try (QueryCursor<javax.cache.Cache.Entry<String, AclRule>> cur = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, AclRule> e : cur) {
                AclRule rule = e.getValue();
                if (rule == null || !rule.isEnabled() || rule.getPrincipalType() == null || rule.getPrincipal() == null) {
                    continue;
                }
                String key = rule.getPrincipalType() + ":" + rule.getPrincipal();
                next.computeIfAbsent(key, k -> new ArrayList<>()).add(rule);
                if (AclRule.ACTION_SUBSCRIBE.equals(rule.getAction())) {
                    subscribeRules = true;
                }
            }
        } catch (Exception e) {
            log.warn("[ClusterAclStore] rebuild local snapshot failed", e);
            return;
        }
        snapshot = next;
        hasSubscribeRules = subscribeRules;
    }

    /** 是否存在生效的 SUBSCRIBE 规则；下发侧快路径借此跳过无谓判定 */
    public static boolean hasSubscribeRules() {
        return hasSubscribeRules;
    }

    public static boolean isAllowedConnect(String clientId, String username) {
        return decide(clientId, username, AclRule.ACTION_CONNECT, null, false);
    }

    public static boolean isAllowedPublish(String clientId, String username, String topic) {
        if (topic == null || topic.isEmpty()) {
            return false;
        }
        return decide(clientId, username, AclRule.ACTION_PUBLISH, topic, false);
    }

    /** SUBSCRIBE 准入：请求 filter 必须是授权 filter 的子集 */
    public static boolean isAllowedSubscribe(String clientId, String username, String topicFilter) {
        String real = TopicFilterUtil.stripShare(topicFilter);
        if (real == null) {
            return false;
        }
        return decide(clientId, username, AclRule.ACTION_SUBSCRIBE, real, true);
    }

    /** 下发侧二次校验：按实际消息 topic 对订阅者的 SUBSCRIBE 规则做匹配 */
    public static boolean isAllowedReadTopic(String clientId, String username, String topic) {
        if (!hasSubscribeRules) {
            return true;
        }
        if (topic == null || topic.isEmpty()) {
            return false;
        }
        return decide(clientId, username, AclRule.ACTION_SUBSCRIBE, topic, false);
    }

    private static boolean decide(String clientId, String username, String action, String topic, boolean subsetMode) {
        Set<AclRule> candidates = new LinkedHashSet<>();
        addRules(candidates, AclRule.PRINCIPAL_USERNAME, username);
        addRules(candidates, AclRule.PRINCIPAL_USERNAME, "*");
        addRules(candidates, AclRule.PRINCIPAL_CLIENT_ID, clientId);
        addRules(candidates, AclRule.PRINCIPAL_CLIENT_ID, "*");
        if (candidates.isEmpty()) {
            return defaultAllow();
        }
        List<MatchedRule> matched = new ArrayList<>();
        for (AclRule rule : candidates) {
            if (!action.equals(rule.getAction())) {
                continue;
            }
            if (AclRule.ACTION_CONNECT.equals(action)) {
                matched.add(new MatchedRule(rule, null));
                continue;
            }
            // 按当前客户端身份展开 ${clientId} / ${username}，再参与主题匹配
            String resolved = TopicFilterUtil.resolvePlaceholders(rule.getTopicFilter(), clientId, username);
            if (resolved == null) {
                continue;
            }
            boolean hit = subsetMode
                    ? TopicFilterUtil.isSubset(resolved, topic)
                    : TopicFilterUtil.isMatch(topic, resolved);
            if (hit) {
                matched.add(new MatchedRule(rule, resolved));
            }
        }
        if (matched.isEmpty()) {
            return defaultAllow();
        }
        matched.sort(Comparator
                .comparingInt((MatchedRule m) -> AclRule.EFFECT_DENY.equals(m.rule.getEffect()) ? 0 : 1)
                .thenComparingInt(m -> m.rule.getPriority())
                .thenComparing((MatchedRule m) -> -TopicFilterUtil.specificity(m.resolvedFilter))
                .thenComparing(m -> m.rule.getId(), Comparator.nullsLast(String::compareTo)));
        return AclRule.EFFECT_ALLOW.equals(matched.get(0).rule.getEffect());
    }

    private static final class MatchedRule {
        private final AclRule rule;
        private final String resolvedFilter;

        private MatchedRule(AclRule rule, String resolvedFilter) {
            this.rule = rule;
            this.resolvedFilter = resolvedFilter;
        }
    }

    private static void addRules(Set<AclRule> out, String principalType, String principal) {
        if (principal == null || principal.isEmpty()) {
            return;
        }
        List<AclRule> rules = snapshot.get(principalType + ":" + principal);
        if (rules != null) {
            out.addAll(rules);
        }
    }

    private static boolean defaultAllow() {
        try {
            var broker = JmqttContext.getJmqttConfig().getBroker();
            return broker == null || broker.getAclDefaultAllow() == null || broker.getAclDefaultAllow();
        } catch (Exception e) {
            return true;
        }
    }

    /** 校验规则字段，返回错误信息；null 表示合法 */
    public static String validate(AclRule rule) {
        if (rule == null) {
            return "规则不能为空";
        }
        if (!AclRule.PRINCIPAL_USERNAME.equals(rule.getPrincipalType())
                && !AclRule.PRINCIPAL_CLIENT_ID.equals(rule.getPrincipalType())) {
            return "主体类型必须为 USERNAME 或 CLIENT_ID";
        }
        if (rule.getPrincipal() == null || rule.getPrincipal().trim().isEmpty() || rule.getPrincipal().length() > 128) {
            return "主体值长度需在 1 ~ 128 个字符之间";
        }
        if (!AclRule.ACTION_CONNECT.equals(rule.getAction())
                && !AclRule.ACTION_PUBLISH.equals(rule.getAction())
                && !AclRule.ACTION_SUBSCRIBE.equals(rule.getAction())) {
            return "动作必须为 CONNECT、PUBLISH 或 SUBSCRIBE";
        }
        if (!AclRule.EFFECT_ALLOW.equals(rule.getEffect()) && !AclRule.EFFECT_DENY.equals(rule.getEffect())) {
            return "效果必须为 ALLOW 或 DENY";
        }
        if (rule.getPriority() < 0 || rule.getPriority() > 1000) {
            return "优先级范围为 0 ~ 1000";
        }
        if (AclRule.ACTION_CONNECT.equals(rule.getAction())) {
            if (rule.getTopicFilter() != null && !rule.getTopicFilter().isEmpty()) {
                return "CONNECT 规则不能配置主题过滤器";
            }
        } else if (!TopicFilterUtil.isValidFilter(rule.getTopicFilter())) {
            return "主题过滤器不合法（# 仅可在末段独占，+ 需独占一段，不支持 $share/ 前缀）";
        } else {
            String placeholderError = TopicFilterUtil.validatePlaceholders(rule.getTopicFilter());
            if (placeholderError != null) {
                return placeholderError;
            }
        }
        return null;
    }

    /** 写入规则并立即在本节点生效，同时广播到其它节点 */
    public static AclRule saveRule(AclRule rule, boolean create) {
        String error = validate(rule);
        if (error != null) {
            throw new IllegalArgumentException(error);
        }
        if (aclCache == null) {
            throw new IllegalStateException("ACL 缓存未初始化");
        }
        long now = System.currentTimeMillis();
        AclRule toStore = new AclRule();
        toStore.setId(create ? UUID.randomUUID().toString() : rule.getId());
        toStore.setPrincipalType(rule.getPrincipalType());
        toStore.setPrincipal(rule.getPrincipal().trim());
        toStore.setAction(rule.getAction());
        toStore.setTopicFilter(rule.getTopicFilter() == null ? null : rule.getTopicFilter().trim());
        toStore.setEffect(rule.getEffect());
        toStore.setPriority(rule.getPriority());
        toStore.setEnabled(rule.isEnabled());
        toStore.setRemark(rule.getRemark());
        toStore.setUpdateTime(now);
        AclRule existing = create ? null : aclCache.get(toStore.getId());
        if (!create && existing == null) {
            return null;
        }
        toStore.setCreateTime(existing != null ? existing.getCreateTime() : now);
        aclCache.put(toStore.getId(), toStore);
        onLocalChange();
        return toStore;
    }

    public static boolean deleteRule(String id) {
        if (aclCache == null || id == null) {
            return false;
        }
        boolean removed = aclCache.remove(id);
        if (removed) {
            onLocalChange();
        }
        return removed;
    }

    public static AclRule setEnabled(String id, boolean enabled) {
        if (aclCache == null || id == null) {
            return null;
        }
        AclRule existing = aclCache.get(id);
        if (existing == null) {
            return null;
        }
        AclRule updated = new AclRule();
        updated.setId(existing.getId());
        updated.setPrincipalType(existing.getPrincipalType());
        updated.setPrincipal(existing.getPrincipal());
        updated.setAction(existing.getAction());
        updated.setTopicFilter(existing.getTopicFilter());
        updated.setEffect(existing.getEffect());
        updated.setPriority(existing.getPriority());
        updated.setEnabled(enabled);
        updated.setRemark(existing.getRemark());
        updated.setCreateTime(existing.getCreateTime());
        updated.setUpdateTime(System.currentTimeMillis());
        aclCache.put(id, updated);
        onLocalChange();
        return updated;
    }

    private static void onLocalChange() {
        rebuildSnapshot();
        Thread.startVirtualThread(ClusterAclStore::revokeDeniedSubscriptions);
        broadcastChange();
    }

    private static void broadcastChange() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }
        try {
            ignite.message(ignite.cluster().forRemotes()).send(ACL_CHANGE_TOPIC, "acl-changed");
        } catch (Exception e) {
            log.warn("[ClusterAclStore] broadcast ACL change failed, fallback to CQ", e);
        }
    }

    public static int countRules() {
        if (aclCache == null) {
            return 0;
        }
        try {
            return queryCount("SELECT COUNT(*) FROM " + ACL_SQL_TABLE);
        } catch (Exception e) {
            log.debug("[ClusterAclStore] count via SQL failed, fallback to size()", e);
            return aclCache.size();
        }
    }

    @Getter
    public static final class PageSlice {
        private final List<AclRule> items;
        private final int total;
        private final int page;
        private final int pageSize;

        public PageSlice(List<AclRule> items, int total, int page, int pageSize) {
            this.items = items;
            this.total = total;
            this.page = page;
            this.pageSize = pageSize;
        }
    }

    /** 分页查询规则，支持主体类型、动作、关键字过滤，按 priority, id 排序 */
    public static PageSlice findPage(int page, int pageSize, String keyword, String principalType, String action) {
        int safePage = Math.max(page, 1);
        int safeSize = Math.min(Math.max(pageSize, 1), 200);
        if (aclCache == null) {
            return new PageSlice(Collections.emptyList(), 0, safePage, safeSize);
        }
        String kw = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
        String pattern = kw.isEmpty() ? null : "%" + escapeLike(kw) + "%";
        List<Object> args = new ArrayList<>();
        StringBuilder where = new StringBuilder(" WHERE 1=1");
        if (principalType != null && !principalType.isEmpty()) {
            where.append(" AND principalType = ?");
            args.add(principalType);
        }
        if (action != null && !action.isEmpty()) {
            where.append(" AND action = ?");
            args.add(action);
        }
        if (pattern != null) {
            where.append(" AND (LOWER(principal) LIKE ? OR LOWER(topicFilter) LIKE ?)");
            args.add(pattern);
            args.add(pattern);
        }
        String sql = "SELECT id FROM " + ACL_SQL_TABLE + where + " ORDER BY priority, id LIMIT ? OFFSET ?";
        String countSql = "SELECT COUNT(*) FROM " + ACL_SQL_TABLE + where;
        List<AclRule> items = new ArrayList<>();
        int total;
        try {
            List<Object> pageArgs = new ArrayList<>(args);
            pageArgs.add(safeSize);
            pageArgs.add((safePage - 1) * safeSize);
            List<String> ids = queryIds(sql, pageArgs.toArray());
            total = queryCount(countSql, args.toArray());
            for (String id : ids) {
                AclRule rule = aclCache.get(id);
                if (rule != null) {
                    items.add(rule);
                }
            }
        } catch (Exception e) {
            log.warn("[ClusterAclStore] SQL findPage failed, fallback to local scan", e);
            return findPageByScan(safePage, safeSize, keyword, principalType, action);
        }
        return new PageSlice(items, total, safePage, safeSize);
    }

    private static String escapeLike(String kw) {
        return kw.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    private static List<String> queryIds(String sql, Object... args) {
        List<String> ids = new ArrayList<>();
        try (QueryCursor<List<?>> cur = aclCache.query(new SqlFieldsQuery(sql).setArgs(args))) {
            for (List<?> row : cur) {
                if (!row.isEmpty() && row.get(0) instanceof String) {
                    ids.add((String) row.get(0));
                }
            }
        }
        return ids;
    }

    private static int queryCount(String sql, Object... args) {
        try (QueryCursor<List<?>> cur = aclCache.query(new SqlFieldsQuery(sql).setArgs(args))) {
            Iterator<List<?>> it = cur.iterator();
            if (it.hasNext()) {
                Object value = it.next().get(0);
                return value instanceof Number ? ((Number) value).intValue() : 0;
            }
        }
        return 0;
    }

    private static PageSlice findPageByScan(int page, int pageSize, String keyword, String principalType, String action) {
        String kw = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
        List<AclRule> all = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, AclRule>> cur = aclCache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, AclRule> e : cur) {
                AclRule r = e.getValue();
                if (r == null) continue;
                if (principalType != null && !principalType.isEmpty() && !principalType.equals(r.getPrincipalType())) continue;
                if (action != null && !action.isEmpty() && !action.equals(r.getAction())) continue;
                if (!kw.isEmpty()) {
                    boolean hit = (r.getPrincipal() != null && r.getPrincipal().toLowerCase(Locale.ROOT).contains(kw))
                            || (r.getTopicFilter() != null && r.getTopicFilter().toLowerCase(Locale.ROOT).contains(kw));
                    if (!hit) continue;
                }
                all.add(r);
            }
        } catch (Exception e) {
            log.warn("[ClusterAclStore] fallback scan failed", e);
            return new PageSlice(Collections.emptyList(), 0, page, pageSize);
        }
        all.sort(Comparator.comparingInt(AclRule::getPriority)
                .thenComparing(AclRule::getId, Comparator.nullsLast(String::compareTo)));
        int total = all.size();
        int from = Math.min((page - 1) * pageSize, total);
        int to = Math.min(from + pageSize, total);
        return new PageSlice(all.subList(from, to), total, page, pageSize);
    }

    /**
     * 规则变更后的存量订阅回收：只处理本节点 owner 的订阅，
     * 避免跨节点删缓存导致订阅 owner 的本地树收不到 REMOVED 事件。
     */
    public static void revokeDeniedSubscriptions() {
        try {
            var matcher = JmqttContext.getSubscriptionMatcher();
            var cache = ClusterCacheRegistry.getSubscriptionCache();
            String self = JmqttContext.currentNodeName();
            if (matcher == null || cache == null || self == null) {
                return;
            }
            List<Subscription> denied = new ArrayList<>();
            try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cur = cache.query(new ScanQuery<>())) {
                for (javax.cache.Cache.Entry<String, Subscription> e : cur) {
                    Subscription sub = e.getValue();
                    if (sub == null || !self.equals(sub.getBrokerId())) {
                        continue;
                    }
                    String username = resolveUsername(sub.getClientId());
                    if (!isAllowedSubscribe(sub.getClientId(), username, sub.getTopic())) {
                        denied.add(sub);
                    }
                }
            }
            for (Subscription sub : denied) {
                matcher.unSubscribe(sub.getTopic(), sub.getClientId());
                JmqttCluster.removeSubscription(sub.getClientId(), sub.getTopic());
                log.info("[ClusterAclStore] revoked denied subscription, clientId={}, topic={}",
                        sub.getClientId(), sub.getTopic());
            }
        } catch (Exception e) {
            log.warn("[ClusterAclStore] revoke denied subscriptions failed", e);
        }
    }

    /** 解析客户端认证身份：优先本地在线连接，其次集群会话状态 */
    public static String resolveUsername(String clientId) {
        if (clientId == null) {
            return null;
        }
        try {
            ClientSession session = ClientManager.getClient(clientId);
            if (session != null && session.getUsername() != null) {
                return session.getUsername();
            }
            SessionState state = JmqttCluster.getSession(clientId);
            return state != null ? state.getUsername() : null;
        } catch (Exception e) {
            log.debug("[ClusterAclStore] resolve username failed, clientId={}", clientId, e);
            return null;
        }
    }
}
