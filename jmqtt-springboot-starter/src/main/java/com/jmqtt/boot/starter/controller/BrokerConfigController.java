package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.BrokerConfigForm;
import com.jmqtt.boot.starter.pojo.vo.BrokerConfigVO;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.config.ConfigSync;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthClient;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthConfig;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthContext;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthDecision;
import com.jmqtt.core.mqtt.auth.external.ExternalAuthTemplate;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import lombok.Data;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** MQTT Broker 运行参数：读取本地生效配置，修改写入集群全局配置缓存并同步到全部节点 */
@RestController
@RequestMapping(JConst.contextPath + "/broker-config")
public class BrokerConfigController {

    private static final String PREFIX = "broker.";
    private static final int MIN_PACKET_SIZE = 1024 * 1024;
    private static final int MAX_PACKET_SIZE = 256 * 1024 * 1024;
    private static final Set<String> ALLOWED_MECHANISMS = Set.of("SCRAM-SHA-1", "SCRAM-SHA-256", "SCRAM-SHA-512");

    /** 所有登录用户可查看 */
    @GetMapping
    public BrokerConfigVO get() {
        // 读取前从全局配置缓存对齐本地，保证页面展示集群真相源，并自愈偶发的事件丢失
        ConfigSync.refreshLocalConfig();
        return BrokerConfigVO.of(JmqttContext.getJmqttConfig().getBroker());
    }

    /** 仅超级用户可修改 */
    @PutMapping
    public BrokerConfigVO update(@RequestBody BrokerConfigForm form) {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可修改 MQTT 配置");
        }
        if (form == null) {
            throw new JmqttWebException("配置内容不能为空");
        }
        Map<String, Object> updates = new LinkedHashMap<>();
        putBool(updates, "anonymous", form.getAnonymous());
        putInt(updates, "maximumQos", form.getMaximumQos(), 0, 2, "最大 QoS");
        putInt(updates, "maximumPacketSize", form.getMaximumPacketSize(), MIN_PACKET_SIZE, MAX_PACKET_SIZE, "最大报文大小");
        putInt(updates, "receiveMaximum", form.getReceiveMaximum(), 1, 65535, "非 QoS 0 最大消息数");
        putInt(updates, "topicAliasMaximum", form.getTopicAliasMaximum(), 0, 65535, "主题别名最大值");
        putBool(updates, "enableDownTopicAlias", form.getEnableDownTopicAlias());
        putInt(updates, "defaultSessionTimeout", form.getDefaultSessionTimeout(), 0, Integer.MAX_VALUE, "会话过期间隔");
        putBool(updates, "useServerKeepalive", form.getUseServerKeepalive());
        putInt(updates, "defaultKeepalive", form.getDefaultKeepalive(), 1, 65535, "默认心跳周期");
        putInt(updates, "connectConcurrency", form.getConnectConcurrency(), 1, 100000, "CONNECT 并发上限");
        putString(updates, "clientIdPrefix", form.getClientIdPrefix(), "客户端 ID 前缀");
        putLong(updates, "maxOfflineMsgNum", form.getMaxOfflineMsgNum(), 1, 1_000_000L, "单客户端最大离线消息数");
        putBool(updates, "wildcardSubscriptionAvailable", form.getWildcardSubscriptionAvailable());
        putBool(updates, "subscriptionIdentifierAvailable", form.getSubscriptionIdentifierAvailable());
        putBool(updates, "sharedSubscriptionAvailable", form.getSharedSubscriptionAvailable());
        putBool(updates, "retainAvailable", form.getRetainAvailable());
        putInt(updates, "maxSubscriptionsPerClient", form.getMaxSubscriptionsPerClient(), 1, 10000, "单客户端最大订阅数");
        putInt(updates, "maxSubscriptionLevel", form.getMaxSubscriptionLevel(), 1, 128, "最大订阅层级");
        putBool(updates, "enableDelayPub", form.getEnableDelayPub());
        putInt(updates, "maxDelayPubConcurrency", form.getMaxDelayPubConcurrency(), 1, 65535, "延迟发布最大并发数");
        putBool(updates, "aclDefaultAllow", form.getAclDefaultAllow());
        putMechanisms(updates, form.getScramSupportedMechanisms());
        putIntPath(updates, PREFIX + "scram.authTimeoutSec", form.getScramAuthTimeoutSec(), 1, 3600, "SCRAM 认证超时时间");
        putBoolPath(updates, "netty.noDelay", form.getNettyNoDelay());
        putBoolPath(updates, "netty.soKeepAlive", form.getNettySoKeepAlive());
        putIntPath(updates, "netty.tcpSndBuf", form.getNettyTcpSndBuf(), 1024, 16 * 1024 * 1024, "TCP 发送缓冲");
        putIntPath(updates, "netty.tcpRcvBuf", form.getNettyTcpRcvBuf(), 1024, 16 * 1024 * 1024, "TCP 接收缓冲");
        putBoolPath(updates, "netty.pooledByteBufAllocatorEnable", form.getNettyPooledByteBufAllocatorEnable());
        applyExternalAuth(updates, form.getExternalAuth());
        applyMetrics(updates, form.getMetrics());

        if (!updates.isEmpty()) {
            ConfigSync.updateGlobalConfig(updates);
        }
        BrokerConfig current = JmqttContext.getJmqttConfig().getBroker();
        return BrokerConfigVO.of(current);
    }

    private static void putInt(Map<String, Object> updates, String key, Integer value,
                               int min, int max, String label) {
        putIntPath(updates, PREFIX + key, value, min, max, label);
    }

    private static void putIntPath(Map<String, Object> updates, String path, Integer value,
                                   int min, int max, String label) {
        if (value == null) {
            return;
        }
        if (value < min || value > max) {
            throw new JmqttWebException(label + " 取值范围为 " + min + " ~ " + max);
        }
        updates.put(path, value);
    }

    private static void putLong(Map<String, Object> updates, String key, Long value,
                                long min, long max, String label) {
        if (value == null) {
            return;
        }
        if (value < min || value > max) {
            throw new JmqttWebException(label + " 取值范围为 " + min + " ~ " + max);
        }
        updates.put(PREFIX + key, value);
    }

    private static void applyMetrics(Map<String, Object> updates, BrokerConfigForm.MetricsConfigForm m) {
        if (m == null) {
            return;
        }
        String path = PREFIX + "metrics.";
        putBoolPath(updates, path + "enabled", m.getEnabled());
        putBoolPath(updates, path + "persist", m.getPersist());
        putIntPath(updates, path + "tickIntervalSec", m.getTickIntervalSec(), 1, 60, "速率窗口间隔");
        putIntPath(updates, path + "flushIntervalSec", m.getFlushIntervalSec(), 1, 300, "累计落盘周期");
        putIntPath(updates, path + "historySeconds", m.getHistorySeconds(), 10, 600, "趋势保留秒数");
        putIntPath(updates, path + "clientTtlSec", m.getClientTtlSec(), 30, 86400, "客户端维度淘汰时间");
        putIntPath(updates, path + "subscriptionTtlSec", m.getSubscriptionTtlSec(), 30, 86400, "订阅维度淘汰时间");
        putIntPath(updates, path + "maxTrackedClients", m.getMaxTrackedClients(), 100, 500_000, "客户端跟踪上限");
        putIntPath(updates, path + "maxTrackedSubscriptions", m.getMaxTrackedSubscriptions(), 100, 1_000_000, "订阅跟踪上限");
        putBoolPath(updates, path + "includeResendInDownlink", m.getIncludeResendInDownlink());
    }

    private static void putBool(Map<String, Object> updates, String key, Boolean value) {
        putBoolPath(updates, PREFIX + key, value);
    }

    private static void putBoolPath(Map<String, Object> updates, String path, Boolean value) {
        if (value != null) {
            updates.put(path, value);
        }
    }

    private static void putString(Map<String, Object> updates, String key, String value, String label) {
        if (value == null) {
            return;
        }
        String trimmed = value.trim();
        if (StrUtil.isBlank(trimmed) || trimmed.length() > 64) {
            throw new JmqttWebException(label + " 长度需在 1 ~ 64 个字符之间");
        }
        updates.put(PREFIX + key, trimmed);
    }

    private static void putMechanisms(Map<String, Object> updates, List<String> mechanisms) {
        if (mechanisms == null) {
            return;
        }
        if (mechanisms.isEmpty()) {
            throw new JmqttWebException("至少选择一种 SCRAM 认证机制");
        }
        Set<String> valid = new LinkedHashSet<>();
        for (String m : mechanisms) {
            if (!ALLOWED_MECHANISMS.contains(m)) {
                throw new JmqttWebException("不支持的 SCRAM 认证机制: " + m);
            }
            valid.add(m);
        }
        updates.put(PREFIX + "scram.supportedMechanisms", new java.util.ArrayList<>(valid));
    }

    private static final Set<String> FORBIDDEN_HEADERS = Set.of(
            "host", "content-length", "connection", "transfer-encoding"
    );
    private static final Set<String> ALLOWED_MODES = Set.of(
            ExternalAuthConfig.MODE_APPEND, ExternalAuthConfig.MODE_REPLACE
    );
    private static final Set<String> ALLOWED_FAIL_POLICIES = Set.of(
            ExternalAuthConfig.FAIL_DENY, ExternalAuthConfig.FAIL_ALLOW
    );

    private static void applyExternalAuth(Map<String, Object> updates,
                                          BrokerConfigForm.ExternalAuthForm ext) {
        if (ext == null) {
            return;
        }
        String path = PREFIX + "externalAuth.";
        putBoolPath(updates, path + "enabled", ext.getEnabled());
        if (ext.getMode() != null) {
            String mode = ext.getMode().trim().toUpperCase(Locale.ROOT);
            if (!ALLOWED_MODES.contains(mode)) {
                throw new JmqttWebException("外部认证模式仅支持 APPEND 或 REPLACE");
            }
            updates.put(path + "mode", mode);
        }
        if (ext.getFailPolicy() != null) {
            String policy = ext.getFailPolicy().trim().toUpperCase(Locale.ROOT);
            if (!ALLOWED_FAIL_POLICIES.contains(policy)) {
                throw new JmqttWebException("外部认证异常策略仅支持 DENY 或 ALLOW");
            }
            updates.put(path + "failPolicy", policy);
        }
        if (ext.getUrl() != null) {
            String url = ext.getUrl().trim();
            if (!url.isEmpty() && !ExternalAuthClient.isValidUrl(url)) {
                throw new JmqttWebException("外部认证 URL 仅支持 http:// 或 https://，且长度不超过 1024 字符");
            }
            updates.put(path + "url", url);
        }
        if (ext.getBodyTemplate() != null) {
            try {
                ExternalAuthTemplate.validateTemplate(ext.getBodyTemplate());
            } catch (IllegalArgumentException e) {
                throw new JmqttWebException("请求体模板无效: " + e.getMessage());
            }
            updates.put(path + "bodyTemplate", ext.getBodyTemplate());
        }
        putIntPath(updates, path + "connectTimeoutMs", ext.getConnectTimeoutMs(), 100, 10000, "建连超时");
        putIntPath(updates, path + "responseTimeoutMs", ext.getResponseTimeoutMs(), 100, 30000, "响应超时");
        putIntPath(updates, path + "leaseTimeoutMs", ext.getLeaseTimeoutMs(), 50, 5000, "连接池等待超时");
        putIntPath(updates, path + "retries", ext.getRetries(), 0, 2, "建连重试次数");
        putIntPath(updates, path + "poolMaxTotal", ext.getPoolMaxTotal(), 1, 2000, "连接池最大连接数");
        putIntPath(updates, path + "poolMaxPerRoute", ext.getPoolMaxPerRoute(), 1, 2000, "单路由最大连接数");
        putLongPath(updates, path + "idleTimeoutMs", ext.getIdleTimeoutMs(), 1000, 3_600_000L, "空闲连接回收时间");
        putLongPath(updates, path + "maxConnLifeMs", ext.getMaxConnLifeMs(), 1000, 3_600_000L, "连接最大存活时间");
        putIntPath(updates, path + "validateAfterInactivityMs", ext.getValidateAfterInactivityMs(),
                0, 60000, "连接复用前校验间隔");
        putBoolPath(updates, path + "tlsInsecureSkipVerify", ext.getTlsInsecureSkipVerify());
        putBoolPath(updates, path + "cacheEnabled", ext.getCacheEnabled());
        putIntPath(updates, path + "cacheSuccessTtlSec", ext.getCacheSuccessTtlSec(), 0, 3600, "允许结果缓存 TTL");
        putIntPath(updates, path + "cacheDenyTtlSec", ext.getCacheDenyTtlSec(), 0, 600, "拒绝结果缓存 TTL");
        putIntPath(updates, path + "cacheMaxSize", ext.getCacheMaxSize(), 100, 100000, "认证缓存最大条目数");
        if (ext.getHeaders() != null) {
            updates.put(path + "headers", buildHeaders(ext.getHeaders()));
        }
    }

    private static void putLongPath(Map<String, Object> updates, String path, Long value,
                                    long min, long max, String label) {
        if (value == null) {
            return;
        }
        if (value < min || value > max) {
            throw new JmqttWebException(label + " 取值范围为 " + min + " ~ " + max);
        }
        updates.put(path, value);
    }

    private static List<ExternalAuthConfig.Header> buildHeaders(List<BrokerConfigForm.HeaderForm> submitted) {
        if (submitted.size() > 50) {
            throw new JmqttWebException("请求头数量不能超过 50 个");
        }
        List<ExternalAuthConfig.Header> result = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        for (BrokerConfigForm.HeaderForm hf : submitted) {
            if (hf == null || StrUtil.isBlank(hf.getName())) {
                continue;
            }
            String name = hf.getName().trim();
            if (name.length() > 128) {
                throw new JmqttWebException("请求头名称不能超过 128 个字符");
            }
            if (FORBIDDEN_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
                throw new JmqttWebException("禁止设置保留请求头: " + name);
            }
            if (!seen.add(name.toLowerCase(Locale.ROOT))) {
                throw new JmqttWebException("请求头重复: " + name);
            }
            String value = hf.getValue() == null ? "" : hf.getValue();
            if (value.length() > 1024) {
                throw new JmqttWebException("请求头值不能超过 1024 个字符: " + name);
            }
            result.add(new ExternalAuthConfig.Header(name, value));
        }
        return result;
    }

    private static ExternalAuthConfig currentExternalAuth() {
        BrokerConfig broker = JmqttContext.getJmqttConfig().getBroker();
        return broker.getExternalAuth() == null ? new ExternalAuthConfig() : broker.getExternalAuth();
    }

    /** 测试外部 HTTP 认证（使用当前表单配置，不落库；仅超级用户） */
    @PostMapping("/external-auth/test")
    public ExternalAuthDecision testExternalAuth(@RequestBody(required = false) ExternalAuthTestForm form) {
        requireSuperuser();
        ExternalAuthTestForm req = form == null ? new ExternalAuthTestForm() : form;
        ExternalAuthConfig cfg = mergeConfigForTest(currentExternalAuth(), req.getExternalAuth());
        if (!ExternalAuthClient.isValidUrl(cfg.getUrl())) {
            throw new JmqttWebException("请先填写合法的外部认证 URL（http/https）");
        }
        ExternalAuthContext ctx = new ExternalAuthContext();
        ctx.setClientId(req.getClientId() == null ? "test-client" : req.getClientId());
        ctx.setUsername(req.getUsername() == null ? "test-user" : req.getUsername());
        ctx.setPassword(req.getPassword() == null ? null : req.getPassword().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        ctx.setRemoteIp(req.getRemoteIp() == null ? "127.0.0.1" : req.getRemoteIp());
        ctx.setProtocolVersion(req.getProtocolVersion() == null ? 5 : req.getProtocolVersion());
        ctx.setCleanStart(Boolean.TRUE.equals(req.getCleanStart()));
        ctx.setKeepAlive(req.getKeepAlive() == null ? 60 : req.getKeepAlive());
        return ExternalAuthClient.getInstance().verify(cfg, ctx, true);
    }

    /** 清空本节点认证缓存（仅超级用户） */
    @PostMapping("/external-auth/cache/clear")
    public Map<String, Object> clearExternalAuthCache() {
        requireSuperuser();
        ExternalAuthClient.getInstance().clearCache();
        return ExternalAuthClient.getInstance().stats();
    }

    /** 认证调用与缓存统计（所有登录用户可读） */
    @GetMapping("/external-auth/stats")
    public Map<String, Object> externalAuthStats() {
        return ExternalAuthClient.getInstance().stats();
    }

    private static ExternalAuthConfig mergeConfigForTest(ExternalAuthConfig base,
                                                         BrokerConfigForm.ExternalAuthForm patch) {
        ExternalAuthConfig c = new ExternalAuthConfig();
        c.setEnabled(true);
        c.setUrl(base.getUrl());
        c.setMode(base.getMode());
        c.setFailPolicy(base.getFailPolicy());
        c.setHeaders(base.getHeaders() == null ? new ArrayList<>() : new ArrayList<>(base.getHeaders()));
        c.setBodyTemplate(base.getBodyTemplate());
        c.setConnectTimeoutMs(base.getConnectTimeoutMs());
        c.setResponseTimeoutMs(base.getResponseTimeoutMs());
        c.setLeaseTimeoutMs(base.getLeaseTimeoutMs());
        c.setRetries(base.getRetries());
        c.setPoolMaxTotal(base.getPoolMaxTotal());
        c.setPoolMaxPerRoute(base.getPoolMaxPerRoute());
        c.setIdleTimeoutMs(base.getIdleTimeoutMs());
        c.setMaxConnLifeMs(base.getMaxConnLifeMs());
        c.setValidateAfterInactivityMs(base.getValidateAfterInactivityMs());
        c.setTlsInsecureSkipVerify(base.isTlsInsecureSkipVerify());
        c.setCacheEnabled(base.isCacheEnabled());
        c.setCacheSuccessTtlSec(base.getCacheSuccessTtlSec());
        c.setCacheDenyTtlSec(base.getCacheDenyTtlSec());
        c.setCacheMaxSize(base.getCacheMaxSize());
        if (patch == null) {
            return c;
        }
        if (patch.getUrl() != null) c.setUrl(patch.getUrl().trim());
        if (patch.getMode() != null) c.setMode(patch.getMode().trim().toUpperCase(Locale.ROOT));
        if (patch.getFailPolicy() != null) c.setFailPolicy(patch.getFailPolicy().trim().toUpperCase(Locale.ROOT));
        if (patch.getBodyTemplate() != null) c.setBodyTemplate(patch.getBodyTemplate());
        if (patch.getHeaders() != null) c.setHeaders(buildHeaders(patch.getHeaders()));
        if (patch.getConnectTimeoutMs() != null) c.setConnectTimeoutMs(patch.getConnectTimeoutMs());
        if (patch.getResponseTimeoutMs() != null) c.setResponseTimeoutMs(patch.getResponseTimeoutMs());
        if (patch.getLeaseTimeoutMs() != null) c.setLeaseTimeoutMs(patch.getLeaseTimeoutMs());
        if (patch.getRetries() != null) c.setRetries(patch.getRetries());
        if (patch.getPoolMaxTotal() != null) c.setPoolMaxTotal(patch.getPoolMaxTotal());
        if (patch.getPoolMaxPerRoute() != null) c.setPoolMaxPerRoute(patch.getPoolMaxPerRoute());
        if (patch.getIdleTimeoutMs() != null) c.setIdleTimeoutMs(patch.getIdleTimeoutMs());
        if (patch.getMaxConnLifeMs() != null) c.setMaxConnLifeMs(patch.getMaxConnLifeMs());
        if (patch.getValidateAfterInactivityMs() != null) c.setValidateAfterInactivityMs(patch.getValidateAfterInactivityMs());
        if (patch.getTlsInsecureSkipVerify() != null) c.setTlsInsecureSkipVerify(patch.getTlsInsecureSkipVerify());
        return c;
    }

    private static void requireSuperuser() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可执行此操作");
        }
    }

    @Data
    public static class ExternalAuthTestForm {
        private String clientId;
        private String username;
        private String password;
        private String remoteIp;
        private Integer protocolVersion;
        private Boolean cleanStart;
        private Integer keepAlive;
        private BrokerConfigForm.ExternalAuthForm externalAuth;
    }
}
