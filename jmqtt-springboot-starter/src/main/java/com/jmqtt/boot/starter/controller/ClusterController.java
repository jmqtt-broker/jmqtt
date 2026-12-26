package com.jmqtt.boot.starter.controller;

import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.ClusterInspectionService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * 监控 - 集群管理：基于 Ignite 拓扑与集群缓存的只读巡检接口。
 * 所有查询对登录用户开放，不涉及动态上下线或配置热改。
 */
@Slf4j
@RestController
@RequestMapping(JConst.contextPath + "/cluster")
public class ClusterController {

    @GetMapping("/summary")
    public ClusterInspectionService.Summary summary() {
        return ClusterInspectionService.summary();
    }

    @GetMapping("/nodes")
    public List<ClusterInspectionService.NodeInfo> nodes() {
        return ClusterInspectionService.nodes();
    }

    @GetMapping("/nodes/{brokerId}")
    public ClusterInspectionService.NodeDetail nodeDetail(@PathVariable("brokerId") String brokerId) {
        ClusterInspectionService.NodeDetail detail = ClusterInspectionService.nodeDetail(brokerId);
        if (detail == null) {
            throw new JmqttWebException("节点不存在或已离开集群");
        }
        return detail;
    }

    @GetMapping("/caches")
    public List<ClusterInspectionService.CacheInfo> caches() {
        return ClusterInspectionService.caches();
    }
}
