package com.jmqtt.boot.starter.session.store;

import com.hazelcast.map.IMap;
import com.jmqtt.boot.starter.session.UserInfo;
import com.jmqtt.core.cluster.JmqttCluster;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class ClusterWebSessionCache implements WebSessionCache {

    /**
     * web登录会话缓存
     */
    private final IMap<String, UserInfo> CACHE;

    public ClusterWebSessionCache() {
        CACHE = JmqttCluster.getCluster().getMap("web-session-cache");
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
