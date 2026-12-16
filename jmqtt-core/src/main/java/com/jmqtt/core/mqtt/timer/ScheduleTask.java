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
}
