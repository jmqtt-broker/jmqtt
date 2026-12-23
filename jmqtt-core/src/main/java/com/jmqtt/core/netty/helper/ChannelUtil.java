package com.jmqtt.core.netty.helper;

import com.jmqtt.core.mqtt.auth.scram.ScramState;
import com.jmqtt.core.mqtt.control.handler.ConnectHandler;
import io.netty.channel.Channel;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.AttributeKey;

public class ChannelUtil {

    private static final AttributeKey<String> clientIdAttr = AttributeKey.valueOf("clientId");

    private static final AttributeKey<String> usernameAttr = AttributeKey.valueOf("username");

    private static final AttributeKey<Integer> versionAttr = AttributeKey.valueOf("version");

    private static final AttributeKey<Boolean> mqtt5Attr = AttributeKey.valueOf("mqtt5");

    public static final AttributeKey<ScramState> SCRAM_STATE_KEY = AttributeKey.valueOf("jmqtt.scram.state");
    public static final AttributeKey<String> PENDING_CLIENT_ID_KEY = AttributeKey.valueOf("jmqtt.pending.clientId");
    public static final AttributeKey<Boolean> AUTH_PENDING_KEY = AttributeKey.valueOf("jmqtt.auth.pending");
    public static final AttributeKey<MqttConnectMessage> CONNECT_MESSAGE_KEY = AttributeKey.valueOf("jmqtt.connect.message");
    public static final AttributeKey<ConnectHandler> CONNECT_HANDLER_KEY = AttributeKey.valueOf("jmqtt.connect.handler");
    public static final AttributeKey<MqttProperties> CONNACK_AUTH_PROPS_KEY = AttributeKey.valueOf("jmqtt.connack.auth.props");

    public static void setClientId(Channel channel,String clientId){
        channel.attr(clientIdAttr).set(clientId);
    }

    public static String getClientId(Channel channel){
        return channel.attr(clientIdAttr).get();
    }

    public static void setUsername(Channel channel, String username){
        channel.attr(usernameAttr).set(username);
    }

    public static String getUsername(Channel channel){
        return channel.attr(usernameAttr).get();
    }

    public static void setVersion(Channel channel, int version){
        channel.attr(versionAttr).set(version);
        channel.attr(mqtt5Attr).set(version == MqttVersion.MQTT_5.protocolLevel());
    }

    public static Integer getVersion(Channel channel) {
        return channel.attr(versionAttr).get();
    }

    public static boolean isMqtt5(Channel channel){
        Boolean b = channel.attr(mqtt5Attr).get();
        return b != null && b;
    }
}
