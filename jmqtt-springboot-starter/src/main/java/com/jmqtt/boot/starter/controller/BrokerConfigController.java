package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.BrokerConfigForm;
import com.jmqtt.boot.starter.pojo.vo.BrokerConfigVO;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.config.ConfigSync;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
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
}
