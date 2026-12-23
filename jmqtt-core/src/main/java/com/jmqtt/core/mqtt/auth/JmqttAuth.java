package com.jmqtt.core.mqtt.auth;

import com.jmqtt.core.cluster.ClusterUserStore;
import com.jmqtt.core.mqtt.auth.scram.ScramPasswordVerifier;

import java.util.List;

/**
 * Connect permission manager
 */
public interface JmqttAuth {

    /**
     * 校验某个客户端的mqtt版本是否符合要求
     * @param version  mqtt版本
     * @return  返回值
     */
    default boolean versionVerify(int version) {
        return true;
    }

    /**
     * 校验某个客户端的clientId是否符合要求
     * @param clientId  客户端clientId
     * @return  返回值
     */
    default boolean clientIdVerify(String clientId) {
        return true;
    }

    /**
     * 校验某个客户端是否在黑名单中（认证前，仅有 clientId / IP）
     * @param remoteAddr    远程IP
     * @param clientId      客户端clientId
     * @return  返回值
     */
    default boolean blacklistVerify(String remoteAddr, String clientId) {
        return true;
    }

    /**
     * 校验某个客户端是否在黑名单中（认证后，username 为认证身份；SCRAM 取 SCRAM 用户名）
     * @param remoteAddr    远程IP
     * @param clientId      客户端clientId
     * @param username      认证后的用户名（匿名连接为 null）
     */
    default boolean blacklistVerify(String remoteAddr, String clientId, String username) {
        return blacklistVerify(remoteAddr, clientId);
    }

    /**
     * verify the clientId,username,password whether true or not
     * @param clientId      客户端clientId
     * @param userName      用户名
     * @param password      密码
     * @param defaultUser   默认用户
     * @param defaultPwd    默认密码
     * @param anonymousEnable   是否允许匿名登录
     * @return  返回值
     */
    default boolean authentication(String clientId,String userName,byte[] password,
                           String defaultUser, String defaultPwd, boolean anonymousEnable) {
        if (anonymousEnable && (userName == null || userName.isEmpty())) {
            return true;
        }
        if (userName == null || password == null) {
            return false;
        }
        ClusterUserStore.UserCredentials cred = ClusterUserStore.get(userName);
        if (cred != null) {
            if (!cred.isEnabled()) return false;
            return ClusterUserStore.verifyPasswordRaw(new String(password), cred.getSalt(), cred.getIterations(), cred.getPasswordHashSha256());
        }
        return defaultUser.equals(userName) && defaultPwd.equals(new String(password));
    }

    /**
     * verify the client's heartbeat time whether the compliance
     * @param clientId  客户端clientId
     * @param time      心跳周期
     * @return  返回值
     */
    default boolean heartbeatTimeVerify(String clientId,int time) {
        return true;
    }

    /**
     * 校验某个客户端是否被允许接入（CONNECT 级 ACL）
     * @param clientId  客户端clientId
     * @param username  认证后的用户名（SCRAM 取 SCRAM 用户名，匿名连接为 null）
     */
    default boolean connectVerify(String clientId, String username) {
        return true;
    }

    /**
     * 校验某个客户端是否可以发布消息到指定主题上
     * @param clientId  客户端clientId
     * @param topic     发布的主题
     * @return  返回值
     */
    default boolean publishVerify(String clientId,String topic) {
        return true;
    }

    /** 带认证身份的发布 ACL 校验；默认委托旧签名，保持实现兼容 */
    default boolean publishVerify(String clientId, String username, String topic) {
        return publishVerify(clientId, topic);
    }

    /**
     * 校验某个客户端是否可以订阅指定主题
     * @param clientId  客户端clientId
     * @param topic     订阅的主题
     * @return  返回值
     */
    default boolean subscribeVerify(String clientId,String topic) {
        return true;
    }

    /** 带认证身份的订阅 ACL 校验；默认委托旧签名，保持实现兼容 */
    default boolean subscribeVerify(String clientId, String username, String topicFilter) {
        return subscribeVerify(clientId, topicFilter);
    }

    default List<String> supportedEnhancedAuthMethods() {
        return List.of();
    }

    default ScramPasswordVerifier getScramVerifier() {
        return null;
    }

    default void onClusterReady() {
    }
}
