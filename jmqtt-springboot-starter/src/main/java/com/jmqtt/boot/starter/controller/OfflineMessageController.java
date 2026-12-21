package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.OfflineMessageVO;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 监控-离线消息：基于集群 offlineMsgCache 的列表、单条删除与按客户端清空。
 * 所有登录用户可查看；删除/清空仅超级用户可操作。
 */
@Slf4j
@RestController
@RequiredArgsConstructor
@RequestMapping(JConst.contextPath + "/offline-messages")
public class OfflineMessageController {

    private static final int DEFAULT_PAGE_SIZE = 10;
    private static final int MAX_PAGE_SIZE = 100;

    @GetMapping
    public PageResult<OfflineMessageVO> list(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "clientId", required = false) String clientId,
            @RequestParam(name = "topic", required = false) String topic) {
        int safePage = Math.max(page, 1);
        int safeSize = pageSize <= 0 ? DEFAULT_PAGE_SIZE : Math.min(pageSize, MAX_PAGE_SIZE);
        IgniteCache<String, List<Message>> cache = JmqttCluster.getOfflineMsgCache();
        if (cache == null) {
            return PageResult.of(new ArrayList<>(), 0, safePage, safeSize);
        }
        String clientKeyword = StrUtil.isBlank(clientId) ? null : clientId.toLowerCase(Locale.ROOT);
        String topicKeyword = StrUtil.isBlank(topic) ? null : topic.toLowerCase(Locale.ROOT);

        List<OfflineMessageVO> all = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, List<Message>>> cursor = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, List<Message>> entry : cursor) {
                String owner = entry.getKey();
                if (clientKeyword != null && (owner == null || !owner.toLowerCase(Locale.ROOT).contains(clientKeyword))) {
                    continue;
                }
                List<Message> messages = entry.getValue();
                if (messages == null) {
                    continue;
                }
                for (int i = 0; i < messages.size(); i++) {
                    Message message = messages.get(i);
                    if (message == null) {
                        continue;
                    }
                    Object topicValue = message.getHeader(MessageHeader.TOPIC);
                    String messageTopic = topicValue == null ? null : String.valueOf(topicValue);
                    if (topicKeyword != null && (messageTopic == null || !messageTopic.toLowerCase(Locale.ROOT).contains(topicKeyword))) {
                        continue;
                    }
                    all.add(toVO(owner, i, messageTopic, message));
                }
            }
        } catch (Exception e) {
            log.warn("[OfflineMessage] scan offline cache failed", e);
            throw new JmqttWebException("读取离线消息失败");
        }

        all.sort(Comparator.comparingLong(OfflineMessageVO::getTimestamp).reversed()
                .thenComparing(OfflineMessageVO::getClientId, Comparator.nullsLast(String::compareTo))
                .thenComparingInt(OfflineMessageVO::getIndex));
        int total = all.size();
        int from = Math.min((safePage - 1) * safeSize, total);
        int to = Math.min(from + safeSize, total);
        return PageResult.of(new ArrayList<>(all.subList(from, to)), total, safePage, safeSize);
    }

    /**
     * 删除离线消息。传 index 则只删除该客户端列表中的一条；不传 index 则清空该客户端全部离线消息。
     */
    @DeleteMapping
    public void delete(@RequestParam(name = "clientId") String clientId,
                       @RequestParam(name = "index", required = false) Integer index) {
        requireSuperuser();
        if (StrUtil.isBlank(clientId)) {
            throw new JmqttWebException("客户端ID不能为空");
        }
        if (index == null) {
            JmqttContext.getSessionStore().clearOfflineMsg(clientId);
            log.info("[OfflineMessage] clear by console, clientId={}, operator={}", clientId, CurrentUser.get().getUsername());
            return;
        }
        IgniteCache<String, List<Message>> cache = JmqttCluster.getOfflineMsgCache();
        if (cache == null) {
            throw new JmqttWebException("离线消息缓存不可用");
        }
        List<Message> existing = cache.get(clientId);
        if (existing == null || index < 0 || index >= existing.size()) {
            throw new JmqttWebException("离线消息不存在或已被清理");
        }
        List<Message> updated = new ArrayList<>(existing);
        updated.remove(index.intValue());
        if (updated.isEmpty()) {
            cache.remove(clientId);
        } else {
            cache.put(clientId, updated);
        }
        log.info("[OfflineMessage] delete by console, clientId={}, index={}, operator={}",
                clientId, index, CurrentUser.get().getUsername());
    }

    private void requireSuperuser() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可管理离线消息");
        }
    }

    private OfflineMessageVO toVO(String owner, int index, String topic, Message message) {
        OfflineMessageVO vo = new OfflineMessageVO();
        vo.setClientId(owner);
        vo.setPublisherClientId(message.getClientId());
        vo.setIndex(index);
        vo.setTopic(topic);
        byte[] payload = message.getPayload();
        vo.setPayload(payload == null ? "" : Base64.getEncoder().encodeToString(payload));
        Object qos = message.getHeader(MessageHeader.QOS);
        vo.setQos(qos instanceof Number n ? n.intValue() : 0);
        Object retain = message.getHeader(MessageHeader.RETAIN);
        vo.setRetain(Boolean.TRUE.equals(retain));
        vo.setTimestamp(message.getStoreTime());

        Map<Integer, Object> props = message.getProperties();
        if (props != null && !props.isEmpty()) {
            Object pfi = props.get(MqttProperties.PAYLOAD_FORMAT_INDICATOR);
            if (pfi != null) {
                vo.setPayloadFormatIndicator(Boolean.TRUE.equals(pfi)
                        || (pfi instanceof Number n && n.intValue() != 0));
            }
            Object expiry = props.get(MqttProperties.PUBLICATION_EXPIRY_INTERVAL);
            if (expiry instanceof Number n && n.intValue() > 0) {
                int interval = n.intValue();
                vo.setMessageExpiryInterval(interval);
                vo.setExpiryTime(message.getStoreTime() + interval * 1000L);
            }
            Object contentType = props.get(MqttProperties.CONTENT_TYPE);
            if (contentType != null) {
                vo.setContentType(String.valueOf(contentType));
            }
            Object responseTopic = props.get(MqttProperties.RESPONSE_TOPIC);
            if (responseTopic != null) {
                vo.setResponseTopic(String.valueOf(responseTopic));
            }
            Object correlation = props.get(MqttProperties.CORRELATION_DATA);
            if (correlation instanceof byte[] bytes) {
                vo.setCorrelationData(new String(bytes, StandardCharsets.UTF_8));
            } else if (correlation != null) {
                vo.setCorrelationData(String.valueOf(correlation));
            }
            Object userProperties = props.get(MqttProperties.USER_PROPERTY);
            if (userProperties instanceof Map<?, ?> map) {
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    vo.getUserProperties().add(new OfflineMessageVO.UserPropertyVO(
                            String.valueOf(entry.getKey()),
                            entry.getValue() == null ? "" : String.valueOf(entry.getValue())));
                }
            }
        }
        return vo;
    }
}
