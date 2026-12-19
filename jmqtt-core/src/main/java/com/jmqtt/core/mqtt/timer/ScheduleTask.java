package com.jmqtt.core.mqtt.timer;

import lombok.*;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ScheduleTask {

    private String timerId;

    private String type;

    private Long expireAt;

    private Long expire;

    private String data;

    private Integer cycle;

    private Integer exec;

    /**
     * 任务归属节点（consistentId），唯一执行者。
     * create 时绑定创建节点，failover 时由存活节点 CAS 抢占。
     * 保持 POJO（不能用 record），否则 Ignite BinaryMarshaller 无法反序列化 final 字段。
     */
    private String ownerBrokerId;
}
