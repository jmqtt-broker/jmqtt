package com.jmqtt.core.config;

import cn.hutool.core.convert.Convert;
import com.jmqtt.core.util.LocalConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.configuration.CacheConfiguration;

import javax.cache.event.CacheEntryEvent;
import javax.cache.event.CacheEntryListener;
import javax.cache.event.CacheEntryUpdatedListener;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.*;

@Slf4j
public class ConfigSync {

    private static final String GLOBAL_CONFIG_CACHE = "jmqtt-global-broker-config";

    public static void syncGlobalConfig(JmqttConfig localConfig) {
        var ignite = com.jmqtt.core.cluster.JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }

        IgniteCache<String, Object> configCache = ignite.getOrCreateCache(configCacheConfig());

        if (configCache.size() > 0) {
            applyCacheToConfig(configCache, localConfig);
        } else {
            Map<String, Object> seed = flatten(localConfig, null);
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
    }

    private static CacheConfiguration<String, Object> configCacheConfig() {
        CacheConfiguration<String, Object> c = new CacheConfiguration<>(GLOBAL_CONFIG_CACHE);
        c.setCacheMode(CacheMode.REPLICATED);
        c.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        c.setDataRegionName("jmqtt-cold");
        return c;
    }

    static Map<String, Object> flatten(Object obj, String prefix) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (obj == null) {
            return result;
        }
        Class<?> clazz = obj.getClass();
        if (clazz.isAnnotationPresent(LocalConfig.class)) {
            return result;
        }
        for (Field field : clazz.getDeclaredFields()) {
            if (field.isAnnotationPresent(LocalConfig.class)) {
                continue;
            }
            if (Modifier.isStatic(field.getModifiers())) {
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
                    result.putAll(flatten(value, key));
                }
            } catch (IllegalAccessException e) {
                log.warn("Cannot read field {} during flatten.", field.getName());
            }
        }
        return result;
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
        if (f == null) return false;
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
        configCache.query(query);
        log.debug("Global config ContinuousQuery listener registered.");
    }

    private static void handleChange(String key, Object value, JmqttConfig config) {
        try {
            if (setPath(config, key, value)) {
                log.info("[ConfigSync] Applied change: {} = {}", key, value);
            }
        } catch (Exception e) {
            log.warn("[ConfigSync] Failed to apply change {}: {}", key, e.getMessage());
        }
    }
}
