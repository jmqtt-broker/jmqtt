package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.ClientDetailVO;
import com.jmqtt.boot.starter.pojo.vo.ClientVO;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.mqtt.store.ExpiredSessionCleanupService;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.netty.session.ClientDisconnectUtil;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 监控 - 客户端列表：基于集群 sessionCache 的会话状态。
 * 支持 clientId/用户名模糊查询、协议版本精确匹配、默认按上线时间倒序、页码分页。
 */
@Slf4j
@RestController
@RequiredArgsConstructor
@RequestMapping(JConst.contextPath + "/clients")
public class ClientController {

    private static final int DEFAULT_PAGE_SIZE = 10;
    private static final int MAX_PAGE_SIZE = 100;

    public static final String STATUS_ONLINE = ExpiredSessionCleanupService.STATUS_ONLINE;
    public static final String STATUS_OFFLINE = ExpiredSessionCleanupService.STATUS_OFFLINE;
    public static final String STATUS_EXPIRED = ExpiredSessionCleanupService.STATUS_EXPIRED;

    @GetMapping
    public PageResult<ClientVO> list(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "keyword", required = false) String keyword,
            @RequestParam(name = "protocolVersion", required = false) String protocolVersion) {
        int safePage = Math.max(page, 1);
        int safePageSize = pageSize <= 0 ? DEFAULT_PAGE_SIZE : Math.min(pageSize, MAX_PAGE_SIZE);

        Integer expectedVersion = parseProtocolVersion(protocolVersion);
        if (expectedVersion != null && expectedVersion < 0) {
            // 非法协议版本：直接返回空页
            return PageResult.of(Collections.emptyList(), 0, safePage, safePageSize);
        }

        String kw = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
        long now = System.currentTimeMillis();
        int defaultTimeoutSec = defaultSessionTimeout();

        List<SessionState> matched = new ArrayList<>();
        IgniteCache<String, SessionState> cache = JmqttCluster.getSessionCache();
        if (cache != null) {
            try (QueryCursor<javax.cache.Cache.Entry<String, SessionState>> cur =
                         cache.query(new ScanQuery<String, SessionState>())) {
                for (javax.cache.Cache.Entry<String, SessionState> e : cur) {
                    SessionState s = e.getValue();
                    if (s == null) continue;
                    if (!matches(s, e.getKey(), kw, expectedVersion)) continue;
                    matched.add(s);
                }
            } catch (Exception ex) {
                log.warn("[ClientController] scan sessionCache failed", ex);
            }
        }

        // 默认按上线时间倒序，时间为空排最后；同时间按 clientId 升序保证分页稳定
        matched.sort(Comparator
                .comparingLong((SessionState s) -> s.getOnlineTime() == null ? Long.MIN_VALUE : s.getOnlineTime())
                .reversed()
                .thenComparing(s -> s.getClientId() == null ? "" : s.getClientId()));

        int total = matched.size();
        int from = Math.min((safePage - 1) * safePageSize, total);
        int to = Math.min(from + safePageSize, total);
        List<ClientVO> pageList = new ArrayList<>(Math.max(0, to - from));
        for (int i = from; i < to; i++) {
            pageList.add(toVO(matched.get(i), now, defaultTimeoutSec));
        }
        return PageResult.of(pageList, total, safePage, safePageSize);
    }

    private boolean matches(SessionState s, String key, String kw, Integer expectedVersion) {
        if (expectedVersion != null && !expectedVersion.equals(s.getVersion())) {
            return false;
        }
        if (kw.isEmpty()) {
            return true;
        }
        String clientId = s.getClientId() != null ? s.getClientId() : key;
        if (clientId != null && clientId.toLowerCase(Locale.ROOT).contains(kw)) {
            return true;
        }
        String username = s.getUsername();
        return username != null && username.toLowerCase(Locale.ROOT).contains(kw);
    }

    private ClientVO toVO(SessionState s, long now, int defaultTimeoutSec) {
        ClientVO vo = new ClientVO();
        fillBase(vo, s, now, defaultTimeoutSec);
        return vo;
    }

    /** 单客户端详情：基本信息/时间/状态 + 订阅列表 + 遗嘱消息 + MQTT 5 连接属性 */
    @GetMapping("/{clientId}")
    public ClientDetailVO detail(@PathVariable("clientId") String clientId) {
        SessionState s = getSession(clientId);
        if (s == null) {
            throw new JmqttWebException("客户端不存在");
        }
        long now = System.currentTimeMillis();
        int defaultTimeoutSec = defaultSessionTimeout();
        ClientDetailVO vo = new ClientDetailVO();
        fillBase(vo, s, now, defaultTimeoutSec);
        vo.setSubscriptions(loadSubscriptions(clientId));
        vo.setWillMessage(loadWillMessage(clientId));
        vo.setConnectionProps(buildConnectionProps(s));
        return vo;
    }

    /**
     * 断开客户端当前连接：仅超级用户可操作。
     * 连接可能在集群其他节点上，委托 ClientDisconnectUtil 按会话 brokerId 定位并在所属节点本地断开。
     */
    @PostMapping("/{clientId}/disconnect")
    public void disconnect(@PathVariable("clientId") String clientId) {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可断开客户端连接");
        }
        SessionState s = getSession(clientId);
        if (s == null) {
            throw new JmqttWebException("客户端不存在");
        }
        long now = System.currentTimeMillis();
        int defaultTimeoutSec = defaultSessionTimeout();
        Long expireTime = resolveExpireTime(s, defaultTimeoutSec);
        if (!STATUS_ONLINE.equals(resolveStatus(s, expireTime, now))) {
            throw new JmqttWebException("客户端当前不在线，无需断开");
        }
        boolean accepted = ClientDisconnectUtil.disconnect(clientId, s.getBrokerId());
        if (!accepted) {
            throw new JmqttWebException("断开失败：未找到该客户端的活动连接，请刷新后重试");
        }
    }

    /**
     * 删除任意状态的客户端会话：仅超级用户可操作。
     * 在线客户端先发送断连请求（MQTT 5 DISCONNECT 0x98 / 3.x 直接关闭），再无条件删除会话及关联资源；
     * 离线/过期客户端直接删除。断连回调检测到会话已删除后不会写回状态，避免复活幽灵会话。
     */
    @DeleteMapping("/{clientId}")
    public Map<String, Object> deleteClient(@PathVariable("clientId") String clientId) {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可删除客户端");
        }
        SessionState s = getSession(clientId);
        if (s == null) {
            throw new JmqttWebException("客户端不存在");
        }
        String status = resolveStatus(s, resolveExpireTime(s, defaultSessionTimeout()), System.currentTimeMillis());
        boolean disconnected = false;
        if (STATUS_ONLINE.equals(status)) {
            disconnected = ClientDisconnectUtil.disconnect(clientId, s.getBrokerId());
            if (!disconnected) {
                log.warn("[ClientController] disconnect before delete not accepted, clientId={}, brokerId={}",
                        clientId, s.getBrokerId());
            }
        }
        if (!ExpiredSessionCleanupService.deleteClientForce(clientId)) {
            throw new JmqttWebException("删除失败：客户端状态已变更，请刷新后重试");
        }
        return Map.of("deleted", 1, "clientId", clientId, "disconnected", disconnected);
    }

    /** 一键清理全集群所有已过期客户端会话：仅超级用户可操作，返回实际清理数量 */
    @PostMapping("/clean-expired")
    public Map<String, Object> cleanExpired() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可清理过期客户端");
        }
        List<String> deleted = ExpiredSessionCleanupService.cleanupAllExpired();
        return Map.of("deleted", deleted.size(), "clientIds", deleted);
    }

    private void fillBase(ClientVO vo, SessionState s, long now, int defaultTimeoutSec) {
        vo.setClientId(s.getClientId());
        vo.setUsername(s.getUsername());
        vo.setVersion(s.getVersion());
        vo.setProtocolVersion(formatProtocolVersion(s.getVersion()));
        Long expireTime = resolveExpireTime(s, defaultTimeoutSec);
        vo.setStatus(resolveStatus(s, expireTime, now));
        vo.setOnlineTime(s.getOnlineTime());
        vo.setOfflineTime(s.getOfflineTime());
        vo.setExpireTime(STATUS_ONLINE.equals(vo.getStatus()) ? null : expireTime);
        vo.setCleanStart(s.getCleanStart());
        vo.setKeepalive(s.getKeepalive());
        vo.setAddress(s.getAddress());
        vo.setBrokerId(s.getBrokerId());
    }

    private SessionState getSession(String clientId) {
        IgniteCache<String, SessionState> cache = JmqttCluster.getSessionCache();
        if (cache == null || clientId == null) {
            return null;
        }
        try {
            return cache.get(clientId);
        } catch (Exception e) {
            log.warn("[ClientController] get session failed, clientId={}", clientId, e);
            return null;
        }
    }

    private List<ClientDetailVO.SubscriptionVO> loadSubscriptions(String clientId) {
        Set<Subscription> subs;
        try {
            subs = JmqttCluster.getSubscriptionsOfClient(clientId);
        } catch (Exception e) {
            log.warn("[ClientController] load subscriptions failed, clientId={}", clientId, e);
            return Collections.emptyList();
        }
        if (subs == null || subs.isEmpty()) {
            return Collections.emptyList();
        }
        List<Subscription> sorted = new ArrayList<>(subs);
        sorted.sort(Comparator.comparing(s -> s.getTopic() == null ? "" : s.getTopic()));
        List<ClientDetailVO.SubscriptionVO> result = new ArrayList<>(sorted.size());
        for (Subscription sub : sorted) {
            ClientDetailVO.SubscriptionVO item = new ClientDetailVO.SubscriptionVO();
            item.setTopic(sub.getTopic());
            item.setQos(sub.getQos());
            SubscriptionOption opt = sub.getOption();
            if (opt != null) {
                item.setNoLocal(opt.getNoLocal());
                item.setRetainAsPublished(opt.getRetainAsPublished());
                item.setRetainHandling(opt.getRetainHandling());
                item.setSubscriptionIdentifier(opt.getSubscriptionIdentifier());
            }
            result.add(item);
        }
        return result;
    }

    private ClientDetailVO.WillMessageVO loadWillMessage(String clientId) {
        Message will;
        try {
            MessageStore store = JmqttContext.getMessageStore();
            will = store != null ? store.getWillMessage(clientId) : null;
        } catch (Exception e) {
            log.warn("[ClientController] load will message failed, clientId={}", clientId, e);
            return null;
        }
        if (will == null) {
            return null;
        }
        ClientDetailVO.WillMessageVO vo = new ClientDetailVO.WillMessageVO();
        Object topic = will.getHeader(MessageHeader.TOPIC);
        vo.setTopic(topic != null ? String.valueOf(topic) : null);
        byte[] payload = will.getPayload();
        vo.setPayload(payload != null ? new String(payload, StandardCharsets.UTF_8) : "");
        Object qos = will.getHeader(MessageHeader.QOS);
        vo.setQos(qos instanceof Number n ? n.intValue() : 0);
        Object retain = will.getHeader(MessageHeader.RETAIN);
        vo.setRetain(retain instanceof Boolean b && b);
        Map<Integer, Object> props = will.getProperties();
        vo.setPayloadFormatIndicator(propBool(props, MqttProperties.PAYLOAD_FORMAT_INDICATOR, false));
        vo.setWillDelayInterval(propInt(props, MqttProperties.WILL_DELAY_INTERVAL, 0));
        vo.setMessageExpiryInterval(propLong(props, MqttProperties.PUBLICATION_EXPIRY_INTERVAL, 0L));
        vo.setContentType(propStr(props, MqttProperties.CONTENT_TYPE));
        vo.setResponseTopic(propStr(props, MqttProperties.RESPONSE_TOPIC));
        Object correlation = props != null ? props.get(MqttProperties.CORRELATION_DATA) : null;
        if (correlation instanceof byte[] bytes) {
            vo.setCorrelationData(new String(bytes, StandardCharsets.UTF_8));
        } else if (correlation != null) {
            vo.setCorrelationData(String.valueOf(correlation));
        }
        vo.setUserProperties(propUserProperties(props));
        return vo;
    }

    private ClientDetailVO.ConnectionPropsVO buildConnectionProps(SessionState s) {
        Map<Integer, Object> props = s.getPropertyMap();
        Integer version = s.getVersion();
        // 非 MQTT 5 且没有属性记录时无连接属性可展示
        if (version == null || version != 5) {
            if (props == null || props.isEmpty()) {
                return null;
            }
        }
        ClientDetailVO.ConnectionPropsVO vo = new ClientDetailVO.ConnectionPropsVO();
        vo.setSessionExpiryInterval(propLong(props, MqttProperties.SESSION_EXPIRY_INTERVAL, 0L));
        vo.setReceiveMaximum(propInt(props, MqttProperties.RECEIVE_MAXIMUM, 65535));
        vo.setMaximumPacketSize(propLong(props, MqttProperties.MAXIMUM_PACKET_SIZE, 0L));
        vo.setTopicAliasMaximum(propInt(props, MqttProperties.TOPIC_ALIAS_MAXIMUM, 0));
        vo.setRequestResponseInfo(propBool(props, MqttProperties.REQUEST_RESPONSE_INFORMATION, false));
        vo.setRequestProblemInfo(propBool(props, MqttProperties.REQUEST_PROBLEM_INFORMATION, false));
        vo.setUserProperties(propUserProperties(props));

        try {
            BrokerConfig broker = JmqttContext.getJmqttConfig().getBroker();
            if (broker != null) {
                vo.setRetainAvailable(Boolean.TRUE.equals(broker.getRetainAvailable()));
                vo.setWildcardSubscriptionAvailable(Boolean.TRUE.equals(broker.getWildcardSubscriptionAvailable()));
                vo.setSharedSubscriptionAvailable(Boolean.TRUE.equals(broker.getSharedSubscriptionAvailable()));
                vo.setSubscriptionIdentifierAvailable(Boolean.TRUE.equals(broker.getSubscriptionIdentifierAvailable()));
                if (vo.getMaximumPacketSize() <= 0 && broker.getMaximumPacketSize() != null) {
                    vo.setMaximumPacketSize(broker.getMaximumPacketSize());
                }
            }
        } catch (Exception e) {
            log.debug("[ClientController] read broker capability config failed", e);
        }
        return vo;
    }

    private List<ClientDetailVO.UserPropertyVO> propUserProperties(Map<Integer, Object> props) {
        List<ClientDetailVO.UserPropertyVO> result = new ArrayList<>();
        if (props == null) return result;
        Object raw = props.get(MqttProperties.USER_PROPERTY);
        if (raw instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                result.add(new ClientDetailVO.UserPropertyVO(
                        String.valueOf(entry.getKey()),
                        entry.getValue() == null ? "" : String.valueOf(entry.getValue())));
            }
        }
        return result;
    }

    private int propInt(Map<Integer, Object> props, Integer key, int def) {
        Object v = props != null ? props.get(key) : null;
        if (v instanceof Number n) return n.intValue();
        if (v instanceof Boolean b) return b ? 1 : 0;
        if (v instanceof String str) {
            try {
                return Integer.parseInt(str);
            } catch (NumberFormatException ignored) {
                return def;
            }
        }
        return def;
    }

    private long propLong(Map<Integer, Object> props, Integer key, long def) {
        Object v = props != null ? props.get(key) : null;
        if (v instanceof Number n) return n.longValue();
        if (v instanceof String str) {
            try {
                return Long.parseLong(str);
            } catch (NumberFormatException ignored) {
                return def;
            }
        }
        return def;
    }

    private boolean propBool(Map<Integer, Object> props, Integer key, boolean def) {
        Object v = props != null ? props.get(key) : null;
        if (v instanceof Boolean b) return b;
        if (v instanceof Number n) return n.intValue() != 0;
        if (v instanceof String str) return "1".equals(str) || "true".equalsIgnoreCase(str);
        return def;
    }

    private String propStr(Map<Integer, Object> props, Integer key) {
        Object v = props != null ? props.get(key) : null;
        if (v == null) return null;
        if (v instanceof byte[] bytes) return new String(bytes, StandardCharsets.UTF_8);
        return String.valueOf(v);
    }

    /** 状态与过期时间判定统一委托给 ExpiredSessionCleanupService，保证列表与删除口径一致 */
    private String resolveStatus(SessionState s, Long expireTime, long now) {
        return ExpiredSessionCleanupService.resolveStatus(s, expireTime, now);
    }

    private Long resolveExpireTime(SessionState s, int defaultTimeoutSec) {
        return ExpiredSessionCleanupService.resolveExpireTime(s, defaultTimeoutSec);
    }

    private int defaultSessionTimeout() {
        return ExpiredSessionCleanupService.defaultSessionTimeout();
    }

    private String formatProtocolVersion(Integer version) {
        if (version == null) return "-";
        return switch (version) {
            case 3 -> "3.1";
            case 4 -> "3.1.1";
            case 5 -> "5.0";
            default -> String.valueOf(version);
        };
    }

    /**
     * 解析前端协议版本筛选值。
     * 支持展示值（3.1 / 3.1.1 / 5.0）与协议级别（3 / 4 / 5）；非法值返回 -1。
     */
    private Integer parseProtocolVersion(String pv) {
        if (StrUtil.isBlank(pv)) return null;
        String s = pv.trim().toLowerCase(Locale.ROOT);
        if (s.startsWith("mqtt")) {
            s = s.substring(4).trim();
        }
        return switch (s) {
            case "3", "3.1" -> 3;
            case "4", "3.1.1" -> 4;
            case "5", "5.0" -> 5;
            default -> -1;
        };
    }
}
