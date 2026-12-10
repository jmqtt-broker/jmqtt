package com.jmqtt.core.config;

import cn.hutool.core.convert.Convert;
import cn.hutool.core.io.FileUtil;
import cn.hutool.json.JSONUtil;
import com.hazelcast.core.EntryAdapter;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.cluster.JmqttCluster;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ConfigSync {

    private static final String GLOBAL_CONFIG_MAP = "jmqtt-global-broker-config-map";
    private static final String CONFIG_INIT_LOCK = "jmqtt-broker-config-init-lock";
    private static final long LOCK_LEASE_SECONDS = 60;
    private static final String SNAPSHOT_FILE = "global-config.json";

    private static volatile File snapshotFile;

    private static final ScheduledExecutorService SNAPSHOT_EXECUTOR =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "jmqtt-config-snapshot");
                t.setDaemon(true);
                return t;
            });
    private static final AtomicBoolean SNAPSHOT_PENDING = new AtomicBoolean(false);

    public static void syncGlobalConfig(JmqttConfig localConfig) {
        HazelcastInstance hz = JmqttCluster.getCluster();
        if (hz == null) {
            return;
        }

        ClusterConfig clusterCfg = localConfig.getCluster();
        snapshotFile = new File(clusterCfg.getNodeDataPath(), SNAPSHOT_FILE);

        IMap<String, Object> configMap = hz.getMap(GLOBAL_CONFIG_MAP);

        if (!configMap.isEmpty()) {
            applyMapToConfig(configMap, localConfig);
            saveSnapshot();
        } else {
            try {
                configMap.lock(CONFIG_INIT_LOCK, LOCK_LEASE_SECONDS, TimeUnit.SECONDS);
                if (!configMap.isEmpty()) {
                    applyMapToConfig(configMap, localConfig);
                } else {
                    Map<String, Object> seed = loadSnapshot();
                    if (seed == null || seed.isEmpty()) {
                        seed = flatten(localConfig, null);
                        log.debug("No snapshot found, using YAML config as seed (node={}).",
                                JmqttCluster.getCluster().getName());
                    } else {
                        log.debug("Loaded {} entries from local snapshot as seed (node={}).",
                                seed.size(), JmqttCluster.getCluster().getName());
                    }
                    configMap.clear();
                    for (Map.Entry<String, Object> e : seed.entrySet()) {
                        configMap.put(e.getKey(), e.getValue());
                    }
                    applyMapToConfig(configMap, localConfig);
                    saveSnapshot();
                }
            } catch (Exception e) {
                log.warn("Failed to initialize global config via distributed lock.", e);
            } finally {
                try {
                    if (configMap.isLocked(CONFIG_INIT_LOCK)) {
                        configMap.unlock(CONFIG_INIT_LOCK);
                    }
                } catch (Exception ignored) {
                }
            }
        }

        registerListener(configMap, localConfig);
    }

    public static void saveSnapshot() {
        HazelcastInstance hz = JmqttCluster.getCluster();
        if (hz == null || snapshotFile == null) {
            return;
        }
        try {
            IMap<String, Object> configMap = hz.getMap(GLOBAL_CONFIG_MAP);
            if (configMap.isEmpty()) {
                return;
            }
            Map<String, Object> data = new LinkedHashMap<>(configMap.entrySet().size());
            for (Map.Entry<String, Object> e : configMap.entrySet()) {
                data.put(e.getKey(), e.getValue());
            }
            FileUtil.writeUtf8String(JSONUtil.toJsonStr(data), snapshotFile);
            log.debug("Saved global config snapshot ({} entries) to {}", data.size(), snapshotFile);
        } catch (Exception e) {
            log.warn("Failed to save global config snapshot.", e);
        }
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> loadSnapshot() {
        if (snapshotFile == null || !snapshotFile.exists()) {
            return null;
        }
        try {
            String json = FileUtil.readUtf8String(snapshotFile);
            Map<String, Object> data = JSONUtil.toBean(json, Map.class);
            if (data.isEmpty()) {
                return null;
            }
            return data;
        } catch (Exception e) {
            log.warn("Failed to load snapshot file {}, will skip: {}", snapshotFile, e.getMessage());
            return null;
        }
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

    static void applyMapToConfig(IMap<String, Object> configMap, JmqttConfig config) {
        int applied = 0;
        for (Map.Entry<String, Object> entry : configMap.entrySet()) {
            if (setPath(config, entry.getKey(), entry.getValue())) {
                applied++;
            }
        }
        log.info("Applied {}/{} global config entries to local JmqttConfig.", applied, configMap.size());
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

    static void registerListener(IMap<String, Object> configMap, JmqttConfig config) {
        configMap.addEntryListener(new EntryAdapter<String, Object>() {
            @Override
            public void entryAdded(EntryEvent<String, Object> event) {
                handleChange(event.getKey(), event.getValue(), config);
            }

            @Override
            public void entryUpdated(EntryEvent<String, Object> event) {
                handleChange(event.getKey(), event.getValue(), config);
            }
        }, true);
        log.debug("Global config EntryListener registered.");
    }

    private static void handleChange(String key, Object value, JmqttConfig config) {
        try {
            if (setPath(config, key, value)) {
                log.info("[ConfigSync] Applied change: {} = {}", key, value);
                scheduleSnapshot();
            }
        } catch (Exception e) {
            log.warn("[ConfigSync] Failed to apply change {}: {}", key, e.getMessage());
        }
    }

    private static void scheduleSnapshot() {
        if (SNAPSHOT_PENDING.compareAndSet(false, true)) {
            SNAPSHOT_EXECUTOR.schedule(() -> {
                try {
                    saveSnapshot();
                } finally {
                    SNAPSHOT_PENDING.set(false);
                }
            }, 2, TimeUnit.SECONDS);
        }
    }
}
