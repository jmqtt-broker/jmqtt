package com.jmqtt.boot.starter.controller;

import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.mqtt.metrics.MetricsInspectionService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 监控 - 消息统计：节点/集群/客户端/订阅的累计消息、累计流量与速率。
 * 查询对所有登录用户开放，重置累计仅超级用户可操作。
 */
@Slf4j
@RestController
@RequestMapping(JConst.contextPath + "/metrics")
public class MetricsController {

    @GetMapping("/overview")
    public MetricsInspectionService.OverviewVO overview(
            @RequestParam(name = "scope", defaultValue = "cluster") String scope) {
        return MetricsInspectionService.overview(scope);
    }

    @GetMapping("/nodes")
    public List<MetricsInspectionService.NodeMetricsVO> nodes() {
        return MetricsInspectionService.nodes();
    }

    @GetMapping("/nodes/{brokerId}")
    public MetricsInspectionService.NodeDetailVO nodeDetail(@PathVariable("brokerId") String brokerId) {
        MetricsInspectionService.NodeDetailVO detail = MetricsInspectionService.nodeDetail(brokerId);
        if (detail == null) {
            throw new JmqttWebException("节点统计不存在");
        }
        return detail;
    }

    @GetMapping("/clients")
    public MetricsInspectionService.MetricsPageVO<MetricsInspectionService.ClientMetricsVO> clients(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "keyword", required = false) String keyword,
            @RequestParam(name = "sortBy", required = false) String sortBy) {
        return MetricsInspectionService.clients(page, pageSize, keyword, sortBy);
    }

    @GetMapping("/clients/{clientId}")
    public MetricsInspectionService.ClientMetricsVO clientDetail(@PathVariable("clientId") String clientId) {
        return MetricsInspectionService.clientDetail(clientId);
    }

    @GetMapping("/subscriptions")
    public MetricsInspectionService.MetricsPageVO<MetricsInspectionService.SubscriptionMetricsVO> subscriptions(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "clientId", required = false) String clientId,
            @RequestParam(name = "topic", required = false) String topic,
            @RequestParam(name = "sortBy", required = false) String sortBy) {
        return MetricsInspectionService.subscriptions(page, pageSize, clientId, topic, sortBy);
    }

    @PostMapping("/reset")
    public Map<String, Object> reset(@RequestParam(name = "scope", defaultValue = "cluster") String scope) {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可重置统计累计");
        }
        MetricsInspectionService.reset(scope);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("success", true);
        result.put("scope", "local".equalsIgnoreCase(scope) ? "local" : "cluster");
        return result;
    }
}
