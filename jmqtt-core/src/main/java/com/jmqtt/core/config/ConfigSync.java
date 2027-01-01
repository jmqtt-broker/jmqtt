package com.jmqtt.core.config;

import cn.hutool.core.convert.Convert;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.configuration.CacheConfiguration;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;

import javax.cache.event.CacheEntryEvent;
import javax.cache.event.CacheEntryUpdatedListener;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
public class ConfigSync {

    private static final String GLOBAL_CONFIG_CACHE = "jmqtt-global-broker-config";

    /** 全局配置变更广播 topic：CQ 之外再走一条 Ignite Messaging 通道，保证远端节点可靠收到 */
    private static final String CONFIG_CHANGE_TOPIC = "jmqtt-global-config-changes";

    /** 配置对象展开的最大层级，防止异常配置结构导致栈溢出 */
    private static final int MAX_FLATTEN_DEPTH = 16;

    /** 按节点持有 CQ 游标引用，防止被 GC 释放导致全局配置监听失效 */
    private static final Map<String, QueryCursor<javax.cache.Cache.Entry<String, Object>>> configQueryCursors =
            new ConcurrentHashMap<>();

    /** 按节点去重 Messaging 监听器，避免重复注册 */
    private static final Set<String> messageListenerNodes = ConcurrentHashMap.newKeySet();

    public static void syncGlobalConfig(JmqttConfig localConfig) {
        var ignite = com.jmqtt.core.cluster.JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }

        IgniteCache<String, Object> configCache = ignite.getOrCreateCache(configCacheConfig());

        if (configCache.size() > 0) {
            applyCacheToConfig(configCache, localConfig);
        } else {
            // 按 JmqttConfig 声明类型展开：Spring @Configuration(StarterConfig) 运行时是 CGLIB 代理，
            // 直接取 obj.getClass() 会遍历到 $$beanFactory / CGLIB$CALLBACK_0 等框架字段
            Map<String, Object> seed = flatten(localConfig, null, JmqttConfig.class);
            if (seed.isEmpty()) {
                log.warn("No config fields to seed.");
            }
            for (Map.Entry<String, Object> e : seed.entrySet()) {
                configCache.put(e.getKey(), e.getValue());
            }
            applyCacheToConfig(configCache, localConfig);
            log.info("Seeded global config cache with {} entries from YAML.", seed.size());
        }

        registerListener(configCache, localConfig);
        registerMessageListener(ignite, localConfig);
    }

    /**
     * 从全局配置缓存重新对齐本地 JmqttConfig。
     * 供控制台读取配置前调用，保证即使某节点 CQ / Messaging 出现短暂异常，页面也展示集群真相源。
     */
    public static void refreshLocalConfig() {
        var ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }
        JmqttConfig config = JmqttContext.getJmqttConfig();
        if (config == null) {
            return;
        }
        try {
            IgniteCache<String, Object> configCache = ignite.getOrCreateCache(configCacheConfig());
            applyCacheToConfig(configCache, config);
        } catch (Exception e) {
            log.warn("[ConfigSync] refresh local config from cache failed", e);
        }
    }

    private static CacheConfiguration<String, Object> configCacheConfig() {
        CacheConfiguration<String, Object> c = new CacheConfiguration<>(GLOBAL_CONFIG_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        return c;
    }

    static Map<String, Object> flatten(Object obj, String prefix) {
        return flatten(obj, prefix, obj == null ? null : obj.getClass());
    }

    /**
     * 按声明类型展开配置字段，而不是运行时 obj.getClass()。
     * Spring @Configuration 子类会被 CGLIB 增强，代理类含 $$beanFactory / CGLIB$CALLBACK_0 等合成字段，
     * 若按运行时类型反射会递归进入 Spring 内部对象图（含 java.lang.reflect.Field.root 自引用）导致 StackOverflowError。
     */
    static Map<String, Object> flatten(Object obj, String prefix, Class<?> declaredType) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (obj == null || declaredType == null) {
            return result;
        }
        flattenInternal(obj, prefix, declaredType, new IdentityHashMap<>(), 0, result);
        return result;
    }

    private static void flattenInternal(Object obj, String prefix, Class<?> declaredType,
                                        IdentityHashMap<Object, Boolean> path, int depth,
                                        Map<String, Object> result) {
        if (depth > MAX_FLATTEN_DEPTH || declaredType.isAnnotationPresent(LocalConfig.class)) {
            return;
        }
        if (path.put(obj, Boolean.TRUE) != null) {
            return;
        }
        try {
            for (Field field : declaredType.getDeclaredFields()) {
                if (field.isAnnotationPresent(LocalConfig.class)
                        || Modifier.isStatic(field.getModifiers())) {
                    continue;
                }
                field.setAccessible(true);
                try {
                    Object value = field.get(obj);
                    if (value == null) {
                        continue;
                    }
                    String key = prefix == null ? field.getName() : prefix + "." + field.getName();
                    if (isFlatValue(value)) {
                        result.put(key, value);
                    } else if (value instanceof Map) {
                        result.put(key, value);
                    } else {
                        flattenInternal(value, key, field.getType(), path, depth + 1, result);
                    }
                } catch (IllegalAccessException e) {
                    log.warn("Cannot read field {} during flatten.", field.getName());
                }
            }
        } finally {
            path.remove(obj);
        }
    }

    static boolean isFlatValue(Object value) {
        if (value == null) return true;
        Class<?> c = value.getClass();
        if (c.isPrimitive()) return true;
        if (Number.class.isAssignableFrom(c)) return true;
        if (Boolean.class == c) return true;
        if (Character.class == c) return true;
        if (CharSequence.class.isAssignableFrom(c)) return true;
        if (Enum.class.isAssignableFrom(c)) return true;
        if (value instanceof Collection) return true;
        if (c.isArray()) return true;
        if (c.getName().startsWith("java.time.")) return true;
        if (c.getName().startsWith("java.util.Date") || c.getName().equals("java.sql.Timestamp")) return true;
        // 框架 / 反射 / NIO 对象一律不展开，避免误入含自引用或循环引用的对象图
        if (c == Class.class || ClassLoader.class.isAssignableFrom(c)) return true;
        if (c.getName().startsWith("java.lang.reflect.") || c.getName().startsWith("java.nio.")) return true;
        if (c.getName().startsWith("org.springframework.")) return true;
        return false;
    }

    static void applyCacheToConfig(IgniteCache<String, Object> configCache, JmqttConfig config) {
        int applied = 0;
        int total = 0;
        try (QueryCursor<javax.cache.Cache.Entry<String, Object>> cur = configCache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, Object> e : cur) {
                total++;
                if (setPath(config, e.getKey(), e.getValue())) {
                    applied++;
                }
            }
        }
        log.info("Applied {}/{} global config entries to local JmqttConfig.", applied, total);
    }

    static boolean setPath(Object root, String path, Object value) {
        String[] parts = path.split("\\.");
        Object current = root;
        for (int i = 0; i < parts.length - 1; i++) {
            current = getField(current, parts[i]);
            if (current == null) return false;
        }
        String name = parts[parts.length - 1];
        Field f = findField(current.getClass(), name);
        if (f == null || f.isAnnotationPresent(LocalConfig.class)) return false;
        try {
            f.setAccessible(true);
            f.set(current, Convert.convert(f.getType(), value));
            return true;
        } catch (Exception e) {
            log.warn("Cannot set path {}: {}", path, e.getMessage());
            return false;
        }
    }

    static Object getField(Object obj, String name) {
        if (obj == null) return null;
        Field f = findField(obj.getClass(), name);
        if (f == null) return null;
        try {
            f.setAccessible(true);
            return f.get(obj);
        } catch (IllegalAccessException e) {
            return null;
        }
    }

    static Field findField(Class<?> clazz, String name) {
        Class<?> c = clazz;
        while (c != null && c != Object.class) {
            try {
                return c.getDeclaredField(name);
            } catch (NoSuchFieldException ignored) {
            }
            c = c.getSuperclass();
        }
        return null;
    }

    static void registerListener(IgniteCache<String, Object> configCache, JmqttConfig config) {
        ContinuousQuery<String, Object> query = new ContinuousQuery<>();
        query.setLocalListener((CacheEntryUpdatedListener<String, Object>) events -> {
            for (CacheEntryEvent<? extends String, ? extends Object> event : events) {
                handleChange(event.getKey(), event.getValue(), config);
            }
        });
        String nodeKey = nodeKey();
        try {
            configQueryCursors.put(nodeKey, configCache.query(query));
            log.info("[ConfigSync] CQ listener registered on node={}", nodeKey);
        } catch (Exception e) {
            log.warn("[ConfigSync] register global config listener failed", e);
        }
    }

    /** 注册 Ignite Messaging 广播监听：与 ClusterMessageDispatcher 同款通道，跨节点可靠送达 */
    private static void registerMessageListener(org.apache.ignite.Ignite ignite, JmqttConfig config) {
        String nodeKey = String.valueOf(ignite.cluster().localNode().consistentId());
        if (!messageListenerNodes.add(nodeKey)) {
            return;
        }
        try {
            ignite.message().localListen(CONFIG_CHANGE_TOPIC, (node, msg) -> {
                if (msg instanceof Map<?, ?> updates) {
                    int applied = 0;
                    for (Map.Entry<?, ?> e : updates.entrySet()) {
                        if (e.getKey() instanceof String key) {
                            try {
                                if (setPath(config, key, e.getValue())) {
                                    applied++;
                                }
                            } catch (Exception ex) {
                                log.warn("[ConfigSync] Failed to apply messaging change {}: {}", key, ex.getMessage());
                            }
                        }
                    }
                    if (applied > 0) {
                        log.info("[ConfigSync] Applied {} config entries via messaging on node={}",
                                applied, nodeKey);
                    }
                }
                return true;
            });
            log.info("[ConfigSync] Messaging listener registered on node={}", nodeKey);
        } catch (Exception e) {
            messageListenerNodes.remove(nodeKey);
            log.warn("[ConfigSync] register messaging listener failed", e);
        }
    }

    private static String nodeKey() {
        try {
            var ignite = JmqttCluster.getCluster();
            return ignite == null ? "unknown" : String.valueOf(ignite.cluster().localNode().consistentId());
        } catch (Exception e) {
            return "unknown";
        }
    }

    /**
     * 更新集群全局配置：写入 jmqtt-global-broker-config 供 CQ 同步到全部节点，
     * 同时立即应用本地 JmqttConfig，消除 CQ 异步投递窗口。
     *
     * @param updates key 为配置路径（如 broker.maximumQos），value 为新值
     */
    public static void updateGlobalConfig(Map<String, Object> updates) {
        if (updates == null || updates.isEmpty()) {
            return;
        }
        var ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            throw new IllegalStateException("集群未启动，无法更新全局配置");
        }
        IgniteCache<String, Object> configCache;
        try {
            configCache = ignite.getOrCreateCache(configCacheConfig());
        } catch (Exception e) {
            throw new IllegalStateException("获取全局配置缓存失败", e);
        }
        JmqttConfig config = JmqttContext.getJmqttConfig();
        if (config == null) {
            throw new IllegalStateException("本地配置未初始化");
        }
        for (Map.Entry<String, Object> e : updates.entrySet()) {
            String key = e.getKey();
            if (!isConfigPath(config, key)) {
                throw new IllegalArgumentException("未知配置项: " + key);
            }
            try {
                configCache.put(key, e.getValue());
                setPath(config, key, e.getValue());
            } catch (Exception ex) {
                throw new IllegalStateException("更新全局配置失败: " + key, ex);
            }
            log.info("[ConfigSync] Updated global config: {} = {}", key, e.getValue());
        }
        // CQ 之外再走 Ignite Messaging 广播：同 ClusterMessageDispatcher 的可靠通道，
        // 避免个别节点 CQ 事件丢失导致配置只在写入节点生效。
        try {
            ignite.message(ignite.cluster().forRemotes()).send(CONFIG_CHANGE_TOPIC, new LinkedHashMap<>(updates));
            log.info("[ConfigSync] Broadcast {} config changes to remote nodes", updates.size());
        } catch (Exception e) {
            log.warn("[ConfigSync] Broadcast global config changes failed, fallback to CQ", e);
        }
    }

    /** 校验配置路径存在且不属于 @LocalConfig 标记的节点级本地配置 */
    static boolean isConfigPath(Object root, String path) {
        if (path == null || path.isEmpty()) {
            return false;
        }
        String[] parts = path.split("\\.");
        Object current = root;
        for (int i = 0; i < parts.length - 1; i++) {
            current = getField(current, parts[i]);
            if (current == null || current.getClass().isAnnotationPresent(LocalConfig.class)) {
                return false;
            }
        }
        Field f = findField(current.getClass(), parts[parts.length - 1]);
        return f != null && !Modifier.isStatic(f.getModifiers())
                && !f.isAnnotationPresent(LocalConfig.class);
    }

    private static void handleChange(String key, Object value, JmqttConfig config) {
        try {
            if (setPath(config, key, value)) {
                log.info("[ConfigSync] Applied change via CQ: {} = {} on node={}", key, value, nodeKey());
            }
        } catch (Exception e) {
            log.warn("[ConfigSync] Failed to apply change {}: {}", key, e.getMessage());
        }
    }
}
