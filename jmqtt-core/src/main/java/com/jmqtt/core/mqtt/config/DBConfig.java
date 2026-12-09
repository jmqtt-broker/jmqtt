package com.jmqtt.core.mqtt.config;

import com.jmqtt.core.config.LocalConfig;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@LocalConfig
public class DBConfig {

    private Boolean useLocal = true;

    private String dataPath = "/opt/jmqtt";

}
