package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.pojo.vo.SubscriptionVO;
import com.jmqtt.boot.starter.pojo.vo.TopicTreeNodeVO;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.metrics.MetricsInspectionService;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.mqtt.subscribe.TopicNodeSnapshot;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 监控-订阅管理：读取集群 subscriptionCache，提供分页列表与筛选。
 * 所有登录用户可查看。不使用自定义 ScanQuery filter lambda（starter 模块类在纯 core 节点不可见，
 * Ignite BinaryMarshaller 反序列化 SerializedLambda 会失败），改为 Java 侧过滤。
 */
@Slf4j
@RestController
@RequestMapping(JConst.contextPath + "/subscriptions")
public class SubscriptionController {

    private static final int DEFAULT_PAGE_SIZE = 10;
    private static final int MAX_PAGE_SIZE = 100;

    @GetMapping
    public PageResult<SubscriptionVO> list(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "clientId", required = false) String clientId,
            @RequestParam(name = "topic", required = false) String topic,
            @RequestParam(name = "qos", required = false) Integer qos) {
        int safePage = Math.max(page, 1);
        int safeSize = pageSize <= 0 ? DEFAULT_PAGE_SIZE : Math.min(pageSize, MAX_PAGE_SIZE);
        IgniteCache<String, Subscription> cache = JmqttCluster.getSubscriptionCache();
        if (cache == null) {
            return PageResult.of(new ArrayList<>(), 0, safePage, safeSize);
        }
        String clientKeyword = StrUtil.isBlank(clientId) ? null : clientId.trim().toLowerCase(Locale.ROOT);
        String topicKeyword = StrUtil.isBlank(topic) ? null : topic.trim().toLowerCase(Locale.ROOT);

        Map<String, MetricsInspectionService.DirectionVO> metricsMap = MetricsInspectionService.subscriptionMetricsMap();
        List<SubscriptionVO> all = new ArrayList<>();
        try (QueryCursor<javax.cache.Cache.Entry<String, Subscription>> cursor = cache.query(new ScanQuery<>())) {
            for (javax.cache.Cache.Entry<String, Subscription> entry : cursor) {
                Subscription sub = entry.getValue();
                if (sub == null || sub.getClientId() == null || sub.getTopic() == null) {
                    continue;
                }
                if (qos != null && sub.getQos() != qos) {
                    continue;
                }
                if (clientKeyword != null && !sub.getClientId().toLowerCase(Locale.ROOT).contains(clientKeyword)) {
                    continue;
                }
                if (topicKeyword != null && !sub.getTopic().toLowerCase(Locale.ROOT).contains(topicKeyword)) {
                    continue;
                }
                all.add(toVO(sub, metricsMap));
            }
        } catch (Exception e) {
            log.warn("[Subscription] scan subscriptionCache failed", e);
            throw new JmqttWebException("读取订阅列表失败");
        }

        all.sort(Comparator.comparing(SubscriptionVO::getClientId, Comparator.nullsLast(String::compareTo))
                .thenComparing(SubscriptionVO::getTopic, Comparator.nullsLast(String::compareTo)));
        int total = all.size();
        int from = Math.min((safePage - 1) * safeSize, total);
        int to = Math.min(from + safeSize, total);
        return PageResult.of(new ArrayList<>(all.subList(from, to)), total, safePage, safeSize);
    }

    /**
     * 按层懒加载订阅树：直接读本节点本地全量订阅树的只读快照，不触发 Ignite 分布式扫描。
     * path 为空返回根节点的直接子节点；所有登录用户可查看。
     */
    @GetMapping("/tree/children")
    public List<TopicTreeNodeVO> treeChildren(
            @RequestParam(name = "path", required = false) String path) {
        try {
            SubscriptionMatcher matcher = JmqttContext.getSubscriptionMatcher();
            if (matcher == null) {
                return new ArrayList<>();
            }
            List<TopicNodeSnapshot> snapshots = matcher.childrenOf(path);
            List<TopicTreeNodeVO> result = new ArrayList<>(snapshots.size());
            for (TopicNodeSnapshot snap : snapshots) {
                TopicTreeNodeVO vo = new TopicTreeNodeVO();
                vo.setName(snap.getName());
                vo.setPath(snap.getPath());
                vo.setDirectCount(snap.getDirectCount());
                vo.setSubscriberCount(snap.getSubscriberCount());
                vo.setHasChildren(snap.isHasChildren());
                vo.setWildcard(snap.isWildcard());
                if (snap.getSubscriptions() != null) {
                    for (Subscription sub : snap.getSubscriptions()) {
                        vo.getSubscriptions().add(toVO(sub));
                    }
                }
                result.add(vo);
            }
            return result;
        } catch (Exception e) {
            log.warn("[Subscription] get tree children failed, path={}", path, e);
            throw new JmqttWebException("读取订阅树失败");
        }
    }

    private SubscriptionVO toVO(Subscription sub) {
        return toVO(sub, java.util.Map.of());
    }

    private SubscriptionVO toVO(Subscription sub,
                                Map<String, MetricsInspectionService.DirectionVO> metricsMap) {
        SubscriptionVO vo = new SubscriptionVO();
        vo.setId(sub.getClientId() + ":" + sub.getTopic());
        vo.setClientId(sub.getClientId());
        vo.setTopic(sub.getTopic());
        vo.setQos(sub.getQos());
        vo.setBrokerId(sub.getBrokerId());
        SubscriptionOption option = sub.getOption();
        if (option != null) {
            vo.setNoLocal(option.getNoLocal());
            vo.setRetainAsPublished(option.getRetainAsPublished());
            vo.setRetainHandling(option.getRetainHandling());
            vo.setSubscriptionIdentifier(option.getSubscriptionIdentifier());
        }
        Map<String, String> props = sub.getProperty();
        if (props != null && !props.isEmpty()) {
            vo.setUserProperties(new java.util.HashMap<>(props));
        }
        vo.setMetrics(metricsMap.get(vo.getId()));
        return vo;
    }
}
