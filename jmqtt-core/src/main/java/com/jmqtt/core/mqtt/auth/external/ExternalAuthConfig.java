package com.jmqtt.core.mqtt.auth.external;

import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 外部 HTTP 认证配置，挂在 BrokerConfig.externalAuth 下，由 ConfigSync 自动同步到集群全部节点。
 * 普通 POJO（禁用 record），兼容 Ignite BinaryMarshaller 与配置缓存序列化。
 */
@Getter
@Setter
public class ExternalAuthConfig {

    public static final String MODE_APPEND = "APPEND";
    public static final String MODE_REPLACE = "REPLACE";
    public static final String FAIL_DENY = "DENY";
    public static final String FAIL_ALLOW = "ALLOW";

    /** 默认请求体模板，占位符在引号内做 JSON 字符串转义 */
    public static final String DEFAULT_BODY_TEMPLATE =
            "{\"clientId\":\"${clientId}\",\"username\":\"${username}\",\"password\":\"${password}\"," +
            "\"remoteIp\":\"${remoteIp}\",\"protocolVersion\":\"${protocolVersion}\"}";

    /** 允许在请求体模板中使用的占位符 */
    public static final List<String> PLACEHOLDERS = List.of(
            "${clientId}", "${username}", "${password}", "${remoteIp}",
            "${protocolVersion}", "${cleanStart}", "${keepAlive}"
    );

    /** 是否启用外部 HTTP 认证，默认关闭 */
    private boolean enabled = false;
    /** 外部认证服务地址，仅允许 http:// 或 https:// */
    private String url = "";
    /** APPEND=本地密码校验通过后再调用；REPLACE=跳过本地密码校验，由外部服务决定（默认） */
    private String mode = MODE_REPLACE;
    /** 超时/5xx/非 JSON 时的兜底策略：DENY（默认）或 ALLOW */
    private String failPolicy = FAIL_DENY;

    /** 静态请求头键值列表 */
    private List<Header> headers = new ArrayList<>();
    /** POST JSON 请求体模板 */
    private String bodyTemplate = DEFAULT_BODY_TEMPLATE;

    /** 建连超时（毫秒） */
    private int connectTimeoutMs = 1000;
    /** 响应超时（毫秒） */
    private int responseTimeoutMs = 3000;
    /** 等待连接池空闲连接超时（毫秒） */
    private int leaseTimeoutMs = 500;
    /** 仅建连失败重试次数，0 ~ 2 */
    private int retries = 0;

    /** 连接池最大连接数 */
    private int poolMaxTotal = 200;
    /** 单路由最大连接数 */
    private int poolMaxPerRoute = 200;
    /** 空闲连接回收时间（毫秒） */
    private long idleTimeoutMs = 60000L;
    /** 连接最大存活时间（毫秒） */
    private long maxConnLifeMs = 300000L;
    /** 空闲后复用前连接校验间隔（毫秒） */
    private int validateAfterInactivityMs = 2000;
    /** 跳过 TLS 证书校验（仅测试环境） */
    private boolean tlsInsecureSkipVerify = true;

    /** 是否启用认证结果缓存 */
    private boolean cacheEnabled = true;
    /** 允许结果的缓存 TTL（秒），0 表示不缓存允许结果 */
    private int cacheSuccessTtlSec = 60;
    /** 拒绝结果的缓存 TTL（秒），0 表示不缓存拒绝结果 */
    private int cacheDenyTtlSec = 10;
    /** 缓存最大条目数 */
    private int cacheMaxSize = 10000;

    /** 影响 HTTP 客户端重建的配置指纹 */
    public String clientFingerprint() {
        return String.join("|",
                safe(url), safe(mode), safe(failPolicy),
                String.valueOf(connectTimeoutMs), String.valueOf(responseTimeoutMs),
                String.valueOf(leaseTimeoutMs), String.valueOf(retries),
                String.valueOf(poolMaxTotal), String.valueOf(poolMaxPerRoute),
                String.valueOf(idleTimeoutMs), String.valueOf(maxConnLifeMs),
                String.valueOf(validateAfterInactivityMs), String.valueOf(tlsInsecureSkipVerify));
    }

    /** 影响认证缓存 key 的配置指纹（敏感请求头值参与摘要，不进日志） */
    public String cacheFingerprint() {
        StringBuilder sb = new StringBuilder();
        sb.append(safe(url)).append('|').append(safe(mode)).append('|').append(safe(failPolicy))
                .append('|').append(safe(bodyTemplate));
        if (headers != null) {
            for (Header h : headers) {
                if (h != null && h.getName() != null) {
                    sb.append('|').append(h.getName()).append('=').append(safe(h.getValue()));
                }
            }
        }
        return sb.toString();
    }

    private static String safe(String s) {
        return s == null ? "" : s;
    }

    /** 静态请求头条目 */
    @Getter
    @Setter
    public static class Header {
        private String name;
        private String value;

        public Header() {
        }

        public Header(String name, String value) {
            this.name = name;
            this.value = value;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof Header other)) return false;
            return Objects.equals(name, other.name) && Objects.equals(value, other.value);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, value);
        }
    }
}
