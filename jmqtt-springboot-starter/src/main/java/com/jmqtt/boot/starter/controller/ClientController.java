package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.pojo.vo.ClientVO;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.model.SessionState;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;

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

    public static final String STATUS_ONLINE = "ONLINE";
    public static final String STATUS_OFFLINE = "OFFLINE";
    public static final String STATUS_EXPIRED = "EXPIRED";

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
        return vo;
    }

    /**
     * 状态判定：
     * - ONLINE：当前在线
     * - cleanStart=true 且已离线：立即过期 → EXPIRED
     * - cleanStart=false：offlineTime + 会话超时得到 expireTime，未到则 OFFLINE，已到则 EXPIRED
     * - NEVER_CONNECTED 等其余情况：EXPIRED
     */
    private String resolveStatus(SessionState s, Long expireTime, long now) {
        SessionState.StateEnum state = s.getState();
        if (state == SessionState.StateEnum.ONLINE) {
            return STATUS_ONLINE;
        }
        if (Boolean.TRUE.equals(s.getCleanStart())) {
            return STATUS_EXPIRED;
        }
        if (state == SessionState.StateEnum.OFFLINE) {
            return expireTime != null && expireTime <= now ? STATUS_EXPIRED : STATUS_OFFLINE;
        }
        return STATUS_EXPIRED;
    }

    /** 过期时间：优先取会话记录的 expireTime；旧数据缺失时按 offlineTime + 会话超时兜底推算 */
    private Long resolveExpireTime(SessionState s, int defaultTimeoutSec) {
        if (Boolean.TRUE.equals(s.getCleanStart())) {
            if (s.getExpireTime() != null) return s.getExpireTime();
            return s.getOfflineTime();
        }
        if (s.getExpireTime() != null) {
            return s.getExpireTime();
        }
        Long offlineTime = s.getOfflineTime();
        if (offlineTime == null) {
            return null;
        }
        int timeoutSec = defaultTimeoutSec;
        Map<Integer, Object> props = s.getPropertyMap();
        if (props != null) {
            Object v = props.get(MqttProperties.SESSION_EXPIRY_INTERVAL);
            if (v instanceof Number n) {
                timeoutSec = n.intValue();
            }
        }
        return offlineTime + Math.max(timeoutSec, 0) * 1000L;
    }

    private int defaultSessionTimeout() {
        try {
            BrokerConfig broker = JmqttContext.getJmqttConfig().getBroker();
            return broker != null ? broker.getDefaultSessionTimeout() : 0;
        } catch (Exception e) {
            return 0;
        }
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
