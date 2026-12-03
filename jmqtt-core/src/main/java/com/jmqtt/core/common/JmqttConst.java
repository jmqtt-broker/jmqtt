package com.jmqtt.core.common;

public interface JmqttConst {

    String MQTT_VERSION_SUPPORT = "mqtt,mqttv3.1,mqttv3.1.1,mqtt5.0";

    String PROJECT = "JMQTT";

    String CLIENT_PROPERTIES = "CLIENT_PROPERTIES_";

    String SHARE_IDENTIFIERS = "$share";
    String SYS_IDENTIFIERS = "$sys";
    String FILE_IDENTIFIERS = "$file";
    String DELAY_IDENTIFIERS = "$delayed";
    String DELAY_PREFIX = DELAY_IDENTIFIERS + "/";

    String WILDCARD_MULTY = "#";

    String WILDCARD_SINGLE = "+";
}
