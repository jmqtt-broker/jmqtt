package com.jmqtt.core.mqtt.config;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.List;

@Getter
@Setter
@NoArgsConstructor
public class ScramConfig {

    private Boolean enable = true;

    private List<String> supportedMechanisms = List.of("SCRAM-SHA-1", "SCRAM-SHA-256", "SCRAM-SHA-512");

    private int iterations = 4096;

    private int saltLength = 16;

    private int authTimeoutSec = 30;

    private int maxAttempts = 3;

}
