package com.jmqtt.boot.starter.session.store;

import com.jmqtt.boot.starter.session.UserInfo;

public interface WebSessionCache {

    /**
     * 默认过期时间，单位秒
     */
    int defaultExpire = 30 * 60;

    void put(String token, UserInfo userInfo);

    UserInfo get(String token);

    boolean exist(String token);

    void remove(String token);

}
