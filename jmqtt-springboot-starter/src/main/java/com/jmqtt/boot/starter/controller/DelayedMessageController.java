package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.DelayedMessageVO;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.timer.ScheduleTask;
import com.jmqtt.core.mqtt.timer.TimerType;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import io.netty.handler.codec.mqtt.MqttProperties;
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
 * 监控-延时消息：基于集群 scheduleTaskCache 中 type=DELAY_PUB 的任务实现列表与删除。
 * 所有登录用户可查看；删除仅超级用户可操作，且必须走 TimerUtil.cancel 以释放延迟消息配额。
 */
@Slf4j
@RestController
@RequestMapping(JConst.contextPath + "/delayed-messages")
public class DelayedMessageController {

    private static final int DEFAULT_PAGE_SIZE = 10;
    private static final int MAX_PAGE_SIZE = 100;
    private static final String DELAY_PUB_TYPE = TimerType.DELAY_PUB.name();

    @GetMapping
    public PageResult<DelayedMessageVO> list(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "clientId", required = false) String clientId,
            @RequestParam(name = "topic", required = false) String topic) {
        int safePage = Math.max(page, 1);
        int safeSize = pageSize <= 0 ? DEFAULT_PAGE_SIZE : Math.min(pageSize, MAX_PAGE_SIZE);
        IgniteCache<String, ScheduleTask> cache = JmqttCluster.getScheduleTaskCache();
        if (cache == null) {
            return PageResult.of(new ArrayList<>(), 0, safePage, safeSize);
        }
        String clientKeyword = StrUtil.isBlank(clientId) ? null : clientId.toLowerCase(Locale.ROOT);
        String topicKeyword = StrUtil.isBlank(topic) ? null : topic.toLowerCase(Locale.ROOT);

        // 不使用 lambda 形式的 ScanQuery filter：Ignite BinaryMarshaller 无法反序列化
        // java.lang.invoke.SerializedLambda，且 starter 中的自定义 filter 类在纯 core 节点不可见。
        // 改为本地按 type 过滤，与离线/保留消息控制器保持一致。
        List<DelayedMessageVO> all = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, ScheduleTask>> cursor = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, ScheduleTask> entry : cursor) {
                ScheduleTask task = entry.getValue();
                if (task == null || !DELAY_PUB_TYPE.equals(task.getType()) || StrUtil.isBlank(task.getData())) {
                    continue;
                }
                DelayedMessageVO vo;
                try {
                    // 与 DELAY_PUB handler 使用同一套反序列化，保证 payload/properties 还原一致
                    Message message = JSONUtil.toBean(task.getData(), Message.class);
                    vo = toVO(task, message);
                } catch (Exception e) {
                    log.warn("[DelayedMessage] parse task data failed, timerId={}", task.getTimerId(), e);
                    continue;
                }
                if (clientKeyword != null && (vo.getClientId() == null
                        || !vo.getClientId().toLowerCase(Locale.ROOT).contains(clientKeyword))) {
                    continue;
                }
                if (topicKeyword != null && (vo.getTopic() == null
                        || !vo.getTopic().toLowerCase(Locale.ROOT).contains(topicKeyword))) {
                    continue;
                }
                all.add(vo);
            }
        } catch (Exception e) {
            log.warn("[DelayedMessage] scan scheduleTaskCache failed", e);
            throw new JmqttWebException("读取延时消息失败");
        }

        // 按计划发送时间升序：最先到点投递的排在最前
        all.sort(Comparator.comparingLong(DelayedMessageVO::getScheduledTime)
                .thenComparing(DelayedMessageVO::getClientId, Comparator.nullsLast(String::compareTo))
                .thenComparing(DelayedMessageVO::getTimerId, Comparator.nullsLast(String::compareTo)));
        int total = all.size();
        int from = Math.min((safePage - 1) * safeSize, total);
        int to = Math.min(from + safeSize, total);
        return PageResult.of(new ArrayList<>(all.subList(from, to)), total, safePage, safeSize);
    }

    /** 删除指定的延时消息（取消定时任务），仅超级用户可操作 */
    @DeleteMapping
    public void delete(@RequestParam(name = "timerId") String timerId) {
        requireSuperuser();
        if (StrUtil.isBlank(timerId)) {
            throw new JmqttWebException("timerId不能为空");
        }
        IgniteCache<String, ScheduleTask> cache = JmqttCluster.getScheduleTaskCache();
        if (cache == null) {
            throw new JmqttWebException("延时消息缓存不可用");
        }
        ScheduleTask task;
        try {
            task = cache.get(timerId);
        } catch (Exception e) {
            log.warn("[DelayedMessage] get task failed, timerId={}", timerId, e);
            throw new JmqttWebException("读取延时消息失败");
        }
        if (task == null || !DELAY_PUB_TYPE.equals(task.getType())) {
            throw new JmqttWebException("延时消息不存在或已发送");
        }
        // 走 TimerUtil.cancel：删缓存 + CQ REMOVED 清各节点 Timeout + 幂等释放 DELAY_PUB 配额
        TimerUtil.cancel(timerId);
        log.info("[DelayedMessage] delete by console, timerId={}, operator={}",
                timerId, CurrentUser.get().getUsername());
    }

    private void requireSuperuser() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可管理延时消息");
        }
    }

    private DelayedMessageVO toVO(ScheduleTask task, Message message) {
        DelayedMessageVO vo = new DelayedMessageVO();
        vo.setTimerId(task.getTimerId());
        vo.setClientId(message.getClientId());
        Object topic = message.getHeader(MessageHeader.TOPIC);
        vo.setTopic(topic == null ? null : String.valueOf(topic));
        byte[] payload = message.getPayload();
        vo.setPayload(payload == null ? "" : Base64.getEncoder().encodeToString(payload));
        Object qos = message.getHeader(MessageHeader.QOS);
        vo.setQos(qos instanceof Number n ? n.intValue() : 0);
        Object retain = message.getHeader(MessageHeader.RETAIN);
        vo.setRetain(Boolean.TRUE.equals(retain));

        long scheduledTime = task.getExpireAt() != null ? task.getExpireAt() * 1000L : 0L;
        long delaySeconds = task.getExpire() != null ? task.getExpire() : 0L;
        long publishTime = message.getStoreTime();
        if (publishTime <= 0) {
            publishTime = Math.max(0L, scheduledTime - delaySeconds * 1000L);
        }
        vo.setPublishTime(publishTime);
        vo.setDelaySeconds(delaySeconds);
        vo.setScheduledTime(scheduledTime);
        vo.setOwnerBrokerId(task.getOwnerBrokerId());

        Map<Integer, Object> props = message.getProperties();
        if (props != null && !props.isEmpty()) {
            Object pfi = props.get(MqttProperties.PAYLOAD_FORMAT_INDICATOR);
            if (pfi != null) {
                vo.setPayloadFormatIndicator(Boolean.TRUE.equals(pfi)
                        || (pfi instanceof Number n && n.intValue() != 0));
            }
            Object expiry = props.get(MqttProperties.PUBLICATION_EXPIRY_INTERVAL);
            if (expiry instanceof Number n && n.intValue() > 0) {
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
                    vo.getUserProperties().add(new DelayedMessageVO.UserPropertyVO(
                            String.valueOf(entry.getKey()),
                            entry.getValue() == null ? "" : String.valueOf(entry.getValue())));
                }
            }
        }
        return vo;
    }
}
