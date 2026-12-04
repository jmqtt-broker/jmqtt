package com.jmqtt.core.mqtt.model;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
public class SubTopic {

    private String topicName;
    private int qos;

    private SubscriptionOption option;

    private Map<String, String> property;

    public SubTopic(String topicName, int qos) {
        this.topicName = topicName;
        this.qos = qos;
    }

}
