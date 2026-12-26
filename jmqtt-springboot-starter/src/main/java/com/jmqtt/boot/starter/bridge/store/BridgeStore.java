package com.jmqtt.boot.starter.bridge.store;

import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.cluster.PersistRegion;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.configuration.CacheConfiguration;

import javax.cache.Cache;
import javax.cache.processor.EntryProcessor;
import javax.cache.processor.MutableEntry;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

/**
 * 桥接配置与规则的 Ignite 存储（WARM 区，PARTITIONED + backups=1）。
 *
 * <p>所有 ScanQuery 不带 lambda filter（避免 SerializedLambda 反序列化失败），
 * 过滤在 Java 侧完成；owner 抢占使用静态顶层 EntryProcessor。
 */
@Slf4j
public final class BridgeStore {

    public static final String BRIDGE_CACHE = "jmqtt-bridge";
    public static final String BRIDGE_RULE_CACHE = "jmqtt-bridge-rule";

    private static IgniteCache<String, BridgeDefinition> definitionCache;
    private static IgniteCache<String, BridgeRule> ruleCache;

    private BridgeStore() {
    }

    public static synchronized void init() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }
        if (definitionCache == null) {
            definitionCache = ignite.getOrCreateCache(definitionCacheConfig());
        }
        if (ruleCache == null) {
            ruleCache = ignite.getOrCreateCache(ruleCacheConfig());
        }
    }

    public static void close() {
        definitionCache = null;
        ruleCache = null;
    }

    private static CacheConfiguration<String, BridgeDefinition> definitionCacheConfig() {
        CacheConfiguration<String, BridgeDefinition> c = new CacheConfiguration<>(BRIDGE_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.WARM.getName());
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        c.setStatisticsEnabled(true);
        return c;
    }

    private static CacheConfiguration<String, BridgeRule> ruleCacheConfig() {
        CacheConfiguration<String, BridgeRule> c = new CacheConfiguration<>(BRIDGE_RULE_CACHE);
        c.setCacheMode(CacheMode.PARTITIONED);
        c.setBackups(1);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName(PersistRegion.WARM.getName());
        c.setRebalanceMode(CacheRebalanceMode.SYNC);
        c.setStatisticsEnabled(true);
        return c;
    }

    private static void ensureReady() {
        if (definitionCache == null || ruleCache == null) {
            init();
        }
    }

    public static List<BridgeDefinition> allDefinitions() {
        ensureReady();
        if (definitionCache == null) return List.of();
        List<BridgeDefinition> list = new ArrayList<>();
        try (QueryCursor<Cache.Entry<String, BridgeDefinition>> cur =
                     definitionCache.query(new ScanQuery<String, BridgeDefinition>())) {
            for (Cache.Entry<String, BridgeDefinition> e : cur) {
                if (e.getValue() != null) list.add(e.getValue());
            }
        } catch (Exception e) {
            log.warn("[BridgeStore] scan definitions failed", e);
        }
        list.sort(Comparator.comparingLong(BridgeDefinition::getCreatedAt));
        return list;
    }

    public static BridgeDefinition getDefinition(String id) {
        ensureReady();
        if (definitionCache == null || id == null) return null;
        try {
            return definitionCache.get(id);
        } catch (Exception e) {
            log.warn("[BridgeStore] get definition failed, id={}", id, e);
            return null;
        }
    }

    public static BridgeDefinition saveDefinition(BridgeDefinition def, boolean create) {
        ensureReady();
        if (definitionCache == null) {
            throw new IllegalStateException("集群未就绪，无法保存桥接器");
        }
        long now = System.currentTimeMillis();
        if (create) {
            def.setId(UUID.randomUUID().toString());
            def.setCreatedAt(now);
        } else {
            BridgeDefinition existing = definitionCache.get(def.getId());
            if (existing == null) return null;
            def.setCreatedAt(existing.getCreatedAt());
            def.setOwnerBrokerId(existing.getOwnerBrokerId());
        }
        def.setUpdatedAt(now);
        definitionCache.put(def.getId(), def);
        return def;
    }

    public static boolean deleteDefinition(String id) {
        ensureReady();
        if (definitionCache == null || ruleCache == null) return false;
        BridgeDefinition existing = definitionCache.get(id);
        if (existing == null) return false;
        for (BridgeRule rule : rulesOf(id)) {
            try {
                ruleCache.remove(rule.getId());
            } catch (Exception e) {
                log.warn("[BridgeStore] remove rule failed, ruleId={}", rule.getId(), e);
            }
        }
        definitionCache.remove(id);
        return true;
    }

    public static BridgeDefinition setEnabled(String id, boolean enabled) {
        ensureReady();
        if (definitionCache == null) return null;
        BridgeDefinition def = definitionCache.get(id);
        if (def == null) return null;
        def.setEnabled(enabled);
        def.setUpdatedAt(System.currentTimeMillis());
        definitionCache.put(id, def);
        return def;
    }

    /** 原子抢占 owner：仅当当前 owner 为 null 或已离开节点时改由 selfBrokerId 接管 */
    public static boolean claimOwner(String id, String selfBrokerId, String deadBrokerId) {
        ensureReady();
        if (definitionCache == null || id == null) return false;
        try {
            return Boolean.TRUE.equals(definitionCache.invoke(id, new ClaimOwnerProcessor(), selfBrokerId, deadBrokerId));
        } catch (Exception e) {
            log.warn("[BridgeStore] claim owner failed, id={}", id, e);
            return false;
        }
    }

    public static List<BridgeRule> rulesOf(String bridgeId) {
        ensureReady();
        if (ruleCache == null || bridgeId == null) return List.of();
        List<BridgeRule> list = new ArrayList<>();
        try (QueryCursor<Cache.Entry<String, BridgeRule>> cur =
                     ruleCache.query(new ScanQuery<String, BridgeRule>())) {
            for (Cache.Entry<String, BridgeRule> e : cur) {
                BridgeRule r = e.getValue();
                if (r != null && bridgeId.equals(r.getBridgeId())) {
                    list.add(r);
                }
            }
        } catch (Exception e) {
            log.warn("[BridgeStore] scan rules failed, bridgeId={}", bridgeId, e);
        }
        list.sort(Comparator.comparingLong(BridgeRule::getCreatedAt));
        return list;
    }

    public static BridgeRule getRule(String id) {
        ensureReady();
        if (ruleCache == null || id == null) return null;
        try {
            return ruleCache.get(id);
        } catch (Exception e) {
            log.warn("[BridgeStore] get rule failed, id={}", id, e);
            return null;
        }
    }

    public static BridgeRule saveRule(BridgeRule rule, boolean create) {
        ensureReady();
        if (ruleCache == null || definitionCache == null) {
            throw new IllegalStateException("集群未就绪，无法保存桥接规则");
        }
        BridgeDefinition def = definitionCache.get(rule.getBridgeId());
        if (def == null) return null;
        long now = System.currentTimeMillis();
        if (create) {
            rule.setId(UUID.randomUUID().toString());
            rule.setCreatedAt(now);
        } else {
            BridgeRule existing = ruleCache.get(rule.getId());
            if (existing == null || !existing.getBridgeId().equals(rule.getBridgeId())) return null;
            rule.setCreatedAt(existing.getCreatedAt());
        }
        rule.setUpdatedAt(now);
        ruleCache.put(rule.getId(), rule);
        return rule;
    }

    public static boolean deleteRule(String id) {
        ensureReady();
        if (ruleCache == null) return false;
        return ruleCache.remove(id);
    }

    public static BridgeRule setRuleEnabled(String id, boolean enabled) {
        ensureReady();
        if (ruleCache == null) return null;
        BridgeRule rule = ruleCache.get(id);
        if (rule == null) return null;
        rule.setEnabled(enabled);
        rule.setUpdatedAt(System.currentTimeMillis());
        ruleCache.put(id, rule);
        return rule;
    }

    /** 静态顶层 EntryProcessor，避免 lambda 序列化产生 SerializedLambda */
    public static final class ClaimOwnerProcessor implements EntryProcessor<String, BridgeDefinition, Boolean> {

        private static final long serialVersionUID = 1L;

        @Override
        public Boolean process(MutableEntry<String, BridgeDefinition> entry, Object... args) {
            BridgeDefinition def = entry.getValue();
            if (def == null) return Boolean.FALSE;
            String self = (String) args[0];
            String dead = (String) args[1];
            String current = def.getOwnerBrokerId();
            if (current != null && !current.equals(dead) && JmqttCluster.aliveBrokerIds().contains(current)) {
                return Boolean.FALSE;
            }
            def.setOwnerBrokerId(self);
            def.setUpdatedAt(System.currentTimeMillis());
            entry.setValue(def);
            return Boolean.TRUE;
        }
    }
}
