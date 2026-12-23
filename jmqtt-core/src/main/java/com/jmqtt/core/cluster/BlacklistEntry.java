package com.jmqtt.core.cluster;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * 黑名单规则（Ignite 缓存值，必须使用普通 POJO，禁止 record）。
 *
 * <p>封禁维度为 CLIENT_ID / USERNAME / IP 三选一，命中即拒绝连接；
 * expireAt 为毫秒时间戳，0 表示永久封禁。
 */
@Getter
@Setter
@NoArgsConstructor
public class BlacklistEntry {

    public static final String TYPE_CLIENT_ID = "CLIENT_ID";
    public static final String TYPE_USERNAME = "USERNAME";
    public static final String TYPE_IP = "IP";

    private String id;
    /** CLIENT_ID / USERNAME / IP */
    private String type;
    /** 封禁值；IP 类型支持精确地址或 CIDR 网段 */
    private String value;
    private boolean enabled = true;
    /** 过期时间戳（毫秒），0 表示永久 */
    private long expireAt;
    private String reason;
    private String createdBy;
    private String updatedBy;
    private long createTime;
    private long updateTime;

    public boolean isExpired(long now) {
        return expireAt > 0 && expireAt <= now;
    }
}
