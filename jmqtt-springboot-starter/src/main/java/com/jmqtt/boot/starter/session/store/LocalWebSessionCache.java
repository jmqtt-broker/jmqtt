package com.jmqtt.boot.starter.session.store;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.Scheduler;
import com.jmqtt.boot.starter.session.UserInfo;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Slf4j
public class LocalWebSessionCache implements WebSessionCache {

    /**
     * web登录会话缓存
     */
    private final Cache<String, UserInfo> CACHE = Caffeine.newBuilder()
            // key过期后处理逻辑
            .removalListener((String key, UserInfo val, RemovalCause cause) -> {
                log.debug("WebSessionCache缓存过期，key: {}, value: {}, reason: {}", key, val, cause);
            })
            .expireAfterWrite(defaultExpire, TimeUnit.SECONDS)
            // 过期时间到后立即触发，默认key过期后不触发回调，等下次调用或者缓存空间不足时才清理过期的key
            .scheduler(Scheduler.forScheduledExecutorService(new ScheduledThreadPoolExecutor(1)))
            // 最大key个数
            .maximumSize(1000000)
            .build();

    @Override
    public void put(String token, UserInfo userInfo) {
        CACHE.put(token, userInfo);
    }

    @Override
    public UserInfo get(String token) {
        return CACHE.getIfPresent(token);
    }

    @Override
    public boolean exist(String token) {
        return get(token) != null;
    }

    @Override
    public void remove(String token) {
        CACHE.invalidate(get(token));
    }
}
