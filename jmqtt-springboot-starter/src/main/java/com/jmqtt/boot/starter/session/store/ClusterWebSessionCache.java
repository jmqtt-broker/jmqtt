package com.jmqtt.boot.starter.session.store;

import com.jmqtt.boot.starter.session.UserInfo;
import com.jmqtt.core.cluster.JmqttCluster;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.cache.CacheMode;

@Slf4j
public class ClusterWebSessionCache implements WebSessionCache {

    private final IgniteCache<String, UserInfo> CACHE;

    public ClusterWebSessionCache() {
        var ignite = JmqttCluster.getCluster();
        CacheConfiguration<String, UserInfo> cfg = new CacheConfiguration<>("web-session-cache");
        cfg.setCacheMode(CacheMode.REPLICATED);
        cfg.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        cfg.setDataRegionName("jmqtt-cold");
        CACHE = ignite.getOrCreateCache(cfg);
    }

    @Override
    public void put(String token, UserInfo userInfo) {
        CACHE.put(token, userInfo);
    }

    @Override
    public UserInfo get(String token) {
        return CACHE.get(token);
    }

    @Override
    public boolean exist(String token) {
        return get(token) != null;
    }

    @Override
    public void remove(String token) {
        CACHE.remove(token);
    }
}
