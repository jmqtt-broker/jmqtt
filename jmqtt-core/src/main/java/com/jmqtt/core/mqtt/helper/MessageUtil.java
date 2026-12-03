package com.jmqtt.core.mqtt.helper;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * transfer message from Message and MqttMessage
 */
public class MessageUtil {

    public static byte[] readBytesFromByteBuf(ByteBuf byteBuf) {
        byte[] bytes = new byte[byteBuf.readableBytes()];
        byteBuf.readBytes(bytes);
        return bytes;
    }

    public static MqttUnsubAckMessage getUnSubAckMessage(int messageId, byte reasonCode) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.UNSUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0);
        MqttMessageIdVariableHeader idVariableHeader = MqttMessageIdVariableHeader.from(messageId);
        if (reasonCode != 0) {
            return new MqttUnsubAckMessage(fixedHeader, idVariableHeader, new MqttUnsubAckPayload(reasonCode));
        }
        return new MqttUnsubAckMessage(fixedHeader, idVariableHeader);
    }

    public static int getMessageId(MqttMessage mqttMessage) {
        MqttMessageIdVariableHeader idVariableHeader = (MqttMessageIdVariableHeader) mqttMessage.variableHeader();
        return idVariableHeader.messageId();
    }

    public static int getMinQos(int qos1, int qos2) {
        return Math.min(qos1, qos2);
    }

    public static int getFixedHeaderLength(int remainingLength) {
        if (remainingLength <= 127) return 2;
        if (remainingLength <= 16383) return 3;
        if (remainingLength <= 2097151) return 4;
        return 5;
    }

    public static int getTotalPacketSize(int remainingLength) {
        return getFixedHeaderLength(remainingLength) + remainingLength;
    }

    public static MqttPublishMessage getPubMessage(Message message, boolean dup) {
        return getPubMessage(message, dup, null, null, false);
    }

    public static MqttPublishMessage getPubMessage(Message message, boolean dup, SubscriptionOption option, String subClientId, boolean isRetain) {
        int qos = (int) message.getHeader(MessageHeader.QOS);
        MqttProperties properties = getProperties(message.getProperties(), subClientId);
        if (properties != null && option != null) {
            Integer subscriptId = option.getSubscriptionIdentifier();
            if (subscriptId != null) {
                properties.add(new MqttProperties.IntegerProperty(
                        MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(),
                        subscriptId));
            }
        }
        String topic = (String) message.getHeader(MessageHeader.TOPIC);
        if (JmqttContext.getJmqttConfig().getBroker().isEnableDownTopicAlias()) {
            int[] downAliasResult = null;
            if (StrUtil.isNotBlank(subClientId) && StrUtil.isNotBlank(topic)) {
                Integer aliasMax = (Integer) JmqttContext.getSessionStore().getClientProperty(
                        subClientId, MqttProperties.MqttPropertyType.TOPIC_ALIAS_MAXIMUM.value());
                if (aliasMax != null && aliasMax > 0) {
                    downAliasResult = TopicAliasManager.getOrAssignDownAlias(subClientId, topic, aliasMax);
                }
            }
            if (downAliasResult != null) {
                if (properties == null) {
                    properties = new MqttProperties();
                }
                properties.add(new MqttProperties.IntegerProperty(
                        MqttProperties.MqttPropertyType.TOPIC_ALIAS.value(), downAliasResult[0]));
                if (downAliasResult[1] == 1) {
                    topic = "";
                }
            }
        }
        int topicLen = topic.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        int variableHeaderLen = 2 + topicLen;
        if (qos > 0) {
            variableHeaderLen += 2;
        }
        if (properties != null) {
            int propsRawLen = calcPropertiesEncodedLength(properties);
            variableHeaderLen += calcVarintLen(propsRawLen) + propsRawLen;
        }
        int payloadLen = message.getPayload() == null ? 0 : message.getPayload().length;
        int remainingLength = variableHeaderLen + payloadLen;

        MqttFixedHeader fixedHeader = new MqttFixedHeader(
                MqttMessageType.PUBLISH,
                dup,
                MqttQoS.valueOf(qos),
                isRetain && option != null && option.getRetainAsPublished(),
                remainingLength);

        MqttPublishVariableHeader publishVariableHeader = new MqttPublishVariableHeader(topic, message.getMsgId(), properties);
        ByteBuf heapBuf;
        if (message.getPayload() == null) {
            heapBuf = Unpooled.EMPTY_BUFFER;
        } else {
            heapBuf = Unpooled.wrappedBuffer(message.getPayload());
        }
        return new MqttPublishMessage(fixedHeader, publishVariableHeader, heapBuf);
    }

    private static int calcVarintLen(int value) {
        int len = 1;
        while (value > 127) {
            value >>>= 7;
            len++;
        }
        return len;
    }

    private static int calcPropertiesEncodedLength(MqttProperties properties) {
        if (properties == null || properties.isEmpty()) {
            return 0;
        }
        int total = 0;
        for (var p : properties.listAll()) {
            total += 1;
            Object value = p.value();
            if (p instanceof MqttProperties.IntegerProperty) {
                if (p.propertyId() == MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()) {
                    total += calcVarintLen((int) value);
                } else {
                    total += 4;
                }
            } else if (p instanceof MqttProperties.BinaryProperty) {
                byte[] data = (byte[]) value;
                total += 2 + (data == null ? 0 : data.length);
            } else if (p instanceof MqttProperties.StringProperty) {
                byte[] data = ((String) value).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                total += 2 + data.length;
            } else if (p instanceof MqttProperties.UserProperty) {
                byte[] kData = ((MqttProperties.StringPair) p.value()).key.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                byte[] vData = ((MqttProperties.StringPair) p.value()).value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                total += 2 + kData.length + 2 + vData.length;
            } else if (p instanceof MqttProperties.UserProperties ups) {
                for (MqttProperties.StringPair pair : ups.value()) {
                    byte[] kData = pair.key.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    byte[] vData = pair.value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    total += 2 + kData.length + 2 + vData.length;
                }
            } else {
                if (value instanceof Number n) {
                    total += 4;
                } else if (value instanceof String s) {
                    byte[] data = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    total += 2 + data.length;
                } else if (value instanceof byte[] b) {
                    total += 2 + b.length;
                } else {
                    total += 4;
                }
            }
        }
        return total;
    }

    private static MqttProperties getProperties(Map<Integer, Object> propertyMap, String subClientId) {
        if (propertyMap != null && !propertyMap.isEmpty()) {
            boolean filterResponseInfo = false;
            if (StrUtil.isNotBlank(subClientId)) {
                Integer reqRespInfo = (Integer) JmqttContext.getSessionStore().getClientProperty(
                        subClientId, MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION.value());
                filterResponseInfo = (reqRespInfo != null && reqRespInfo == 0);
            }
            MqttProperties properties = new MqttProperties();
            for (Map.Entry<Integer, Object> entry : propertyMap.entrySet()) {
                int k = entry.getKey();
                Object v = entry.getValue();
                if (k == MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()) {
                    continue;
                }
                if (filterResponseInfo && (k == MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value()
                        || k == MqttProperties.MqttPropertyType.CORRELATION_DATA.value())) {
                    continue;
                }
                if (k == MqttProperties.MqttPropertyType.USER_PROPERTY.value()) {
                    if (v instanceof Map<?, ?> userPropMap) {
                        userPropMap.forEach((uk, uv) -> {
                            properties.add(new MqttProperties.UserProperty((String) uk, (String) uv));
                        });
                    }
                } else if (v instanceof String) {
                    properties.add(new MqttProperties.StringProperty(k, (String) v));
                } else if (v instanceof Integer) {
                    if (k == MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()) {
                        // TopicAlias 方向独立，下行 Broker 会为订阅方独立分配，忽略发布方上行别名
                    } else {
                        properties.add(new MqttProperties.IntegerProperty(k, (int) v));
                    }
                }
            }
            return properties;
        }
        return null;
    }

    public static MqttMessage getSubAckMessage(int messageId, List<Integer> qos) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.SUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0);
        MqttMessageIdVariableHeader idVariableHeader = MqttMessageIdVariableHeader.from(messageId);
        MqttSubAckPayload subAckPayload = new MqttSubAckPayload(qos);
        return new MqttSubAckMessage(fixedHeader, idVariableHeader, subAckPayload);
    }

    public static MqttMessage getPingRespMessage() {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PINGRESP, false, MqttQoS.AT_MOST_ONCE, false, 0);
        return new MqttMessage(fixedHeader);
    }

    public static MqttMessage getPubReplyMessage(int messageId, MqttMessageType type,
                                                 byte reasonCode, MqttProperties properties, boolean isDup) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(type, isDup, MqttQoS.AT_MOST_ONCE, false, 0);
        MqttPubReplyMessageVariableHeader variableHeader = new MqttPubReplyMessageVariableHeader(messageId, reasonCode, properties);
        return new MqttMessage(fixedHeader, variableHeader);
    }

    public static MqttConnAckMessage getConnectAckMessage(MqttConnectReturnCode returnCode,
                                                          boolean sessionPresent,
                                                          MqttProperties properties) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.CONNACK, false, MqttQoS.AT_MOST_ONCE, false, 0);
        MqttConnAckVariableHeader variableHeader;
        if (properties != null && !properties.isEmpty()) {
            variableHeader = new MqttConnAckVariableHeader(returnCode, sessionPresent, properties);
        } else {
            variableHeader = new MqttConnAckVariableHeader(returnCode, sessionPresent);
        }
        return new MqttConnAckMessage(fixedHeader, variableHeader);
    }

    public static MqttMessage getDisconnectMessage(byte reasonCode) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.DISCONNECT, false, MqttQoS.AT_MOST_ONCE, false, 0);
        MqttReasonCodeAndPropertiesVariableHeader variableHeader = new MqttReasonCodeAndPropertiesVariableHeader(reasonCode, null);
        return new MqttMessage(fixedHeader, variableHeader);
    }

    public static MqttMessage getDisconnectMessage(Reason reason, boolean includeReasonString) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.DISCONNECT, false, MqttQoS.AT_MOST_ONCE, false, 0);
        MqttProperties properties = null;
        if (includeReasonString) {
            properties = new MqttProperties();
            properties.add(new MqttProperties.StringProperty(MqttProperties.MqttPropertyType.REASON_STRING.value(), reason.getReasonString()));
        }
        MqttReasonCodeAndPropertiesVariableHeader variableHeader = new MqttReasonCodeAndPropertiesVariableHeader(reason.getReasonCode(), properties);
        return new MqttMessage(fixedHeader, variableHeader);
    }

    public static MqttMessage getDisconnectMessage(Reason reason) {
        return getDisconnectMessage(reason, true);
    }

    public static void sendDisconnect(ClientSession session, Reason reason) {
        ChannelHandlerContext ctx = session.getCtx();
        if (session.isMqtt5()) {
            String clientId = session.getClientId();
            Integer reqProbInfo = (Integer) JmqttContext.getSessionStore().getClientProperty(
                    clientId, MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION.value());
            boolean includeReasonString = (reqProbInfo == null || reqProbInfo != 0);
            ctx.writeAndFlush(getDisconnectMessage(reason, includeReasonString)).addListener(future -> {
                if (future.isDone() && ctx.channel().isActive()) {
                    ctx.close();
                }
            });
        } else {
            ctx.close();
        }
    }

    public static void sendDisconnectSync(ClientSession session, Reason reason) {
        ChannelHandlerContext ctx = session.getCtx();
        if (session.isMqtt5()) {
            String clientId = session.getClientId();
            Integer reqProbInfo = (Integer) JmqttContext.getSessionStore().getClientProperty(
                    clientId, MqttProperties.MqttPropertyType.REQUEST_PROBLEM_INFORMATION.value());
            boolean includeReasonString = (reqProbInfo == null || reqProbInfo != 0);
            try {
                ChannelFuture future = ctx.writeAndFlush(getDisconnectMessage(reason, includeReasonString)).sync();
                if (future.isDone() && ctx.channel().isActive()) {
                    ctx.close();
                }
            } catch (InterruptedException e) {
                ctx.close();
            }
        } else {
            ctx.close();
        }
    }

    public static Map<Integer, Object> propertyMap(MqttProperties properties) {
        if (properties == null || properties.isEmpty()) {
            return null;
        }
        Map<Integer, Object> propertyMap = new HashMap<>();
        properties.listAll().forEach(p -> {
            if (p instanceof MqttProperties.BinaryProperty) {
                propertyMap.put(p.propertyId(), new String((byte[]) p.value()));
            } else if (p instanceof MqttProperties.UserProperties userProperties) {
                Map<String, String> userProperty = new HashMap<>();
                List<MqttProperties.StringPair> value = userProperties.value();
                value.forEach(pair -> {
                    userProperty.put(pair.key, pair.value);
                });
                if (!userProperty.isEmpty()) {
                    propertyMap.put(p.propertyId(), userProperty);
                }
            } else {
                propertyMap.put(p.propertyId(), p.value());
            }
        });
        return propertyMap;
    }

}
