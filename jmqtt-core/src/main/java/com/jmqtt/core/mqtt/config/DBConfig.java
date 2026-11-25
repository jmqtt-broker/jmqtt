package com.jmqtt.core.mqtt.config;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
public class DBConfig {

    private Boolean useLocal = true;

    private String dataPath = "/opt/jmqtt";

}
