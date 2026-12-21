package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.pojo.vo.RetainedMessageForm;
import com.jmqtt.boot.starter.pojo.vo.RetainedMessageVO;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.store.MessageStore;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 监控-保留消息：基于集群 retainCache 的列表、发布与删除。
 * 所有登录用户可查看；发布/删除仅超级用户可操作。
 */
@Slf4j
@RestController
@RequiredArgsConstructor
@RequestMapping(JConst.contextPath + "/retained-messages")
public class RetainedMessageController {

    private static final int DEFAULT_PAGE_SIZE = 10;
    private static final int MAX_PAGE_SIZE = 100;
    /** 发布时记录在原 Message headers 中的展示编码，便于控制台还原载荷 */
    private static final String HEADER_WEB_ENCODING = "webEncoding";

    @GetMapping
    public PageResult<RetainedMessageVO> list(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "topic", required = false) String topic,
            @RequestParam(name = "clientId", required = false) String clientId) {
        int safePage = Math.max(page, 1);
        int safeSize = pageSize <= 0 ? DEFAULT_PAGE_SIZE : Math.min(pageSize, MAX_PAGE_SIZE);
        IgniteCache<String, Message> cache = JmqttCluster.getRetainCache();
        if (cache == null) {
            return PageResult.of(new ArrayList<>(), 0, safePage, safeSize);
        }
        String topicKeyword = StrUtil.isBlank(topic) ? null : topic.toLowerCase(Locale.ROOT);
        String clientKeyword = StrUtil.isBlank(clientId) ? null : clientId.toLowerCase(Locale.ROOT);
        List<RetainedMessageVO> all = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, Message>> cursor = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, Message> entry : cursor) {
                Message value = entry.getValue();
                if (value == null) {
                    continue;
                }
                String key = entry.getKey();
                if (topicKeyword != null && (key == null || !key.toLowerCase(Locale.ROOT).contains(topicKeyword))) {
                    continue;
                }
                String publisher = value.getClientId();
                if (clientKeyword != null && (publisher == null || !publisher.toLowerCase(Locale.ROOT).contains(clientKeyword))) {
                    continue;
                }
                all.add(toVO(key, value));
            }
        } catch (Exception e) {
            log.warn("[RetainedMessage] scan retain cache failed", e);
            throw new JmqttWebException("读取保留消息失败");
        }
        all.sort(Comparator.comparingLong(RetainedMessageVO::getTimestamp).reversed()
                .thenComparing(RetainedMessageVO::getTopic, Comparator.nullsLast(String::compareTo)));
        int total = all.size();
        int from = Math.min((safePage - 1) * safeSize, total);
        int to = Math.min(from + safeSize, total);
        return PageResult.of(new ArrayList<>(all.subList(from, to)), total, safePage, safeSize);
    }

    @PostMapping
    public RetainedMessageVO publish(@RequestBody RetainedMessageForm form) {
        requireSuperuser();
        if (form == null || StrUtil.isBlank(form.getTopic())) {
            throw new JmqttWebException("Topic不能为空");
        }
        String topic = form.getTopic().trim();
        if (topic.contains("+") || topic.contains("#")) {
            throw new JmqttWebException("发布Topic不能包含通配符 + 或 #");
        }
        BrokerConfig brokerConfig = JmqttContext.getJmqttConfig().getBroker();
        if (!Boolean.TRUE.equals(brokerConfig.getRetainAvailable())) {
            throw new JmqttWebException("Broker未开启保留消息功能");
        }
        int qos = form.getQos() == null ? 1 : form.getQos();
        if (qos < 1 || qos > 2) {
            throw new JmqttWebException("保留消息请使用 QoS 1 或 QoS 2（QoS 0 会清除保留消息）");
        }
        byte[] payload;
        try {
            payload = StrUtil.isBlank(form.getPayload()) ? new byte[0] : Base64.getDecoder().decode(form.getPayload());
        } catch (IllegalArgumentException e) {
            throw new JmqttWebException("消息载荷不是合法的 Base64 编码");
        }
        if (payload.length == 0) {
            throw new JmqttWebException("消息内容不能为空");
        }

        Message message = new Message();
        message.setStoreTime(System.currentTimeMillis());
        message.setMsgId(0);
        message.setClientId("console-" + CurrentUser.get().getUsername());
        message.setPayload(payload);
        Map<String, Object> headers = new HashMap<>();
        headers.put(MessageHeader.TOPIC, topic);
        headers.put(MessageHeader.QOS, qos);
        headers.put(MessageHeader.RETAIN, true);
        headers.put(MessageHeader.DUP, false);
        headers.put(MessageHeader.REMAINING_LENGTH, payload.length);
        headers.put(HEADER_WEB_ENCODING, StrUtil.isBlank(form.getEncoding()) ? "plain" : form.getEncoding());
        message.setHeaders(headers);
        message.setProperties(buildProperties(form));

        MessageStore store = JmqttContext.getMessageStore();
        store.retainHandle(message);
        JmqttContext.getMessageDispatcher().accept(message);
        log.info("[RetainedMessage] publish by console, topic={}, operator={}", topic, CurrentUser.get().getUsername());
        return toVO(topic, message);
    }

    @DeleteMapping
    public void delete(@RequestParam(name = "topic") String topic) {
        requireSuperuser();
        if (StrUtil.isBlank(topic)) {
            throw new JmqttWebException("Topic不能为空");
        }
        MessageStore store = JmqttContext.getMessageStore();
        if (!store.clearRetainMessage(topic)) {
            throw new JmqttWebException("保留消息不存在或删除失败");
        }
        // 按 MQTT 语义向订阅者推送空载荷消息，使其清除本地保留状态
        Message clear = new Message();
        clear.setStoreTime(System.currentTimeMillis());
        clear.setMsgId(0);
        clear.setClientId("console-" + CurrentUser.get().getUsername());
        clear.setPayload(new byte[0]);
        Map<String, Object> headers = new HashMap<>();
        headers.put(MessageHeader.TOPIC, topic);
        headers.put(MessageHeader.QOS, 1);
        headers.put(MessageHeader.RETAIN, true);
        headers.put(MessageHeader.DUP, false);
        headers.put(MessageHeader.REMAINING_LENGTH, 0);
        clear.setHeaders(headers);
        clear.setProperties(new HashMap<>());
        JmqttContext.getMessageDispatcher().accept(clear);
        log.info("[RetainedMessage] delete by console, topic={}, operator={}", topic, CurrentUser.get().getUsername());
    }

    private void requireSuperuser() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可管理保留消息");
        }
    }

    private Map<Integer, Object> buildProperties(RetainedMessageForm form) {
        Map<Integer, Object> props = new HashMap<>();
        if (form.getPayloadFormatIndicator() != null) {
            props.put(MqttProperties.PAYLOAD_FORMAT_INDICATOR, form.getPayloadFormatIndicator());
        }
        if (form.getMessageExpiryInterval() != null && form.getMessageExpiryInterval() > 0) {
            props.put(MqttProperties.PUBLICATION_EXPIRY_INTERVAL, form.getMessageExpiryInterval());
        }
        if (StrUtil.isNotBlank(form.getContentType())) {
            props.put(MqttProperties.CONTENT_TYPE, form.getContentType());
        }
        if (StrUtil.isNotBlank(form.getResponseTopic())) {
            props.put(MqttProperties.RESPONSE_TOPIC, form.getResponseTopic());
        }
        if (StrUtil.isNotBlank(form.getCorrelationData())) {
            props.put(MqttProperties.CORRELATION_DATA,
                    form.getCorrelationData().getBytes(StandardCharsets.UTF_8));
        }
        if (form.getUserProperties() != null && !form.getUserProperties().isEmpty()) {
            Map<String, String> userProps = new HashMap<>();
            for (RetainedMessageForm.UserPropertyForm item : form.getUserProperties()) {
                if (item != null && StrUtil.isNotBlank(item.getKey())) {
                    userProps.put(item.getKey(), item.getValue() == null ? "" : item.getValue());
                }
            }
            if (!userProps.isEmpty()) {
                props.put(MqttProperties.USER_PROPERTY, userProps);
            }
        }
        return props;
    }

    private RetainedMessageVO toVO(String topic, Message message) {
        RetainedMessageVO vo = new RetainedMessageVO();
        vo.setTopic(topic);
        byte[] payload = message.getPayload();
        vo.setPayload(payload == null ? "" : Base64.getEncoder().encodeToString(payload));
        Object encoding = message.getHeader(HEADER_WEB_ENCODING);
        vo.setEncoding(encoding == null ? "plain" : String.valueOf(encoding));
        Object qos = message.getHeader(MessageHeader.QOS);
        vo.setQos(qos instanceof Number n ? n.intValue() : 0);
        Object retain = message.getHeader(MessageHeader.RETAIN);
        vo.setRetain(retain == null || Boolean.TRUE.equals(retain));
        vo.setTimestamp(message.getStoreTime());
        vo.setClientId(message.getClientId());
        Map<Integer, Object> props = message.getProperties();
        if (props != null && !props.isEmpty()) {
            Object pfi = props.get(MqttProperties.PAYLOAD_FORMAT_INDICATOR);
            if (pfi != null) {
                vo.setPayloadFormatIndicator(Boolean.TRUE.equals(pfi)
                        || (pfi instanceof Number n && n.intValue() != 0));
            }
            Object expiry = props.get(MqttProperties.PUBLICATION_EXPIRY_INTERVAL);
            if (expiry instanceof Number n) {
                vo.setMessageExpiryInterval(n.intValue());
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
                    vo.getUserProperties().add(new RetainedMessageVO.UserPropertyVO(
                            String.valueOf(entry.getKey()),
                            entry.getValue() == null ? "" : String.valueOf(entry.getValue())));
                }
            }
        }
        return vo;
    }
}
