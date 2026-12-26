package com.jmqtt.core.mqtt.metrics;

import lombok.Data;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * 单节点最近 60 个 1s 速率槽位（按时间从旧到新排列），仅存 VOLATILE 区，不持久化。
 * 普通 POJO，禁用 Java record（Ignite BinaryMarshaller 红线）。
 */
@Data
public class MetricsTrendSnapshot implements Serializable {

    private static final long serialVersionUID = 1L;

    private String brokerId;
    private List<MetricsCounterSnapshot> points = new ArrayList<>();
}
