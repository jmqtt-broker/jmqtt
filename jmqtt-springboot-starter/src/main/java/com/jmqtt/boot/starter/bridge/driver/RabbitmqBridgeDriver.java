package com.jmqtt.boot.starter.bridge.driver;

import com.jmqtt.boot.starter.bridge.AbstractBridgeDriver;
import com.jmqtt.boot.starter.bridge.BridgeContext;
import com.jmqtt.boot.starter.bridge.TopicExpressionResolver;
import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.core.mqtt.bridge.PublishEvent;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.security.KeyManagementException;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;

/**
 * RabbitMQ 桥接驱动：Sink 与 Source 双向支持，全部由 starter 管理。
 *
 * <p>Sink：按规则 {@code targetTopic} 作为 routingKey 发布到配置级 exchange（空则 default exchange），
 * 携带 jmqtt_topic / jmqtt_client_id / jmqtt_qos / jmqtt_retain 消息头，开启 publisher confirms。
 *
 * <p>Source：若配置 {@code sourceQueue} 则直接消费该队列；否则按规则自动声明 exchange、
 * durable 队列 {@code jmqtt-bridge-{bridgeId}-{ruleId}} 并以 topicFilter（MQTT {@code +} 转 AMQP {@code *}）
 * 作为 bindingKey 绑定，手动 ack 且仅在成功注入 Broker 后确认。
 */
@Slf4j
public class RabbitmqBridgeDriver extends AbstractBridgeDriver {

    private static final String HEADER_TOPIC = "jmqtt_topic";
    private static final String HEADER_CLIENT_ID = "jmqtt_client_id";
    private static final String HEADER_QOS = "jmqtt_qos";
    private static final String HEADER_RETAIN = "jmqtt_retain";

    private Connection connection;
    private Channel sinkChannel;
    private Channel sourceChannel;
    private final List<String> consumerTags = new ArrayList<>();

    @Override
    protected void doStart(BridgeDefinition def, List<BridgeRule> rules, BridgeContext ctx) {
        ConnectionFactory factory = newFactory(def);
        try {
            this.connection = factory.newConnection("jmqtt-bridge-" + def.getId());
        } catch (IOException | TimeoutException e) {
            throw new IllegalStateException("RabbitMQ connection failed", e);
        }
        String exchange = strConfig(def, "exchange", "");
        String exchangeType = strConfig(def, "exchangeType", "topic");
        boolean hasSink = rules.stream().anyMatch(r ->
                r.isEnabled() && BridgeRule.DIRECTION_SINK.equals(r.getDirection()));
        boolean hasSource = rules.stream().anyMatch(r ->
                r.isEnabled() && BridgeRule.DIRECTION_SOURCE.equals(r.getDirection()));
        try {
            if (hasSink) {
                this.sinkChannel = connection.createChannel();
                sinkChannel.confirmSelect();
                if (!exchange.isEmpty()) {
                    sinkChannel.exchangeDeclare(exchange, exchangeType, true);
                }
            }
            if (hasSource) {
                this.sourceChannel = connection.createChannel();
                sourceChannel.basicQos(64);
                setupSourceConsumers(def, rules, ctx, exchange, exchangeType);
            }
        } catch (IOException e) {
            doStop();
            throw new IllegalStateException("RabbitMQ channel init failed", e);
        }
    }

    @Override
    protected void deliver(BridgeRule rule, PublishEvent event) throws Exception {
        Channel ch = sinkChannel;
        if (ch == null || !ch.isOpen()) {
            throw new IllegalStateException("RabbitMQ sink channel not initialized");
        }
        String routingKey = rule.getTargetTopic();
        if (routingKey == null || routingKey.isBlank()) {
            throw new IllegalStateException("RabbitMQ routingKey is blank");
        }
        long ts = event.getStoreTime() > 0 ? event.getStoreTime() : System.currentTimeMillis();
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .contentType("application/octet-stream")
                .deliveryMode(2)
                .timestamp(new Date(ts))
                .headers(Map.of(
                        HEADER_TOPIC, nullToEmpty(event.getTopic()),
                        HEADER_CLIENT_ID, nullToEmpty(event.getClientId()),
                        HEADER_QOS, String.valueOf(event.getQos()),
                        HEADER_RETAIN, String.valueOf(event.isRetain())))
                .build();
        ch.basicPublish(strConfig(def, "exchange", ""), routingKey, props, event.copyPayload());
        ch.waitForConfirmsOrDie(10_000);
    }

    private void setupSourceConsumers(BridgeDefinition def, List<BridgeRule> rules, BridgeContext ctx,
                                      String exchange, String exchangeType) throws IOException {
        String sourceQueue = strConfig(def, "sourceQueue", "");
        DeliverCallback deliverCallback = (consumerTag, delivery) ->
                handleDelivery(def, rules, ctx, delivery);
        CancelCallback cancelCallback = tag ->
                log.warn("[Bridge-RabbitMQ] consumer cancelled, bridgeId={}, tag={}", def.getId(), tag);
        for (BridgeRule rule : rules) {
            if (!rule.isEnabled() || !BridgeRule.DIRECTION_SOURCE.equals(rule.getDirection())) {
                continue;
            }
            String queue;
            if (!sourceQueue.isEmpty()) {
                queue = sourceQueue;
            } else {
                if (exchange.isEmpty()) {
                    throw new IllegalStateException("RabbitMQ SOURCE requires 'exchange' or 'sourceQueue' config");
                }
                sourceChannel.exchangeDeclare(exchange, exchangeType, true);
                queue = "jmqtt-bridge-" + def.getId() + "-" + rule.getId();
                sourceChannel.queueDeclare(queue, true, false, false, null);
                sourceChannel.queueBind(queue, exchange, bindingKey(exchangeType, rule.getTopicFilter()));
            }
            String tag = sourceChannel.basicConsume(queue, false, deliverCallback, cancelCallback);
            consumerTags.add(tag);
            log.info("[Bridge-RabbitMQ] consuming queue={}, bridgeId={}, ruleId={}",
                    queue, def.getId(), rule.getId());
        }
    }

    private void handleDelivery(BridgeDefinition def, List<BridgeRule> rules,
                                BridgeContext ctx, Delivery delivery) {
        long deliveryTag = delivery.getEnvelope().getDeliveryTag();
        byte[] body = delivery.getBody();
        String routingKey = delivery.getEnvelope().getRoutingKey();
        String sourceTopic = routingKey;
        AMQP.BasicProperties props = delivery.getProperties();
        if (props != null && props.getHeaders() != null
                && props.getHeaders().get(HEADER_TOPIC) instanceof String headerTopic
                && !headerTopic.isEmpty()) {
            sourceTopic = headerTopic;
        }
        boolean anySuccess = false;
        try {
            for (BridgeRule rule : rules) {
                if (!rule.isEnabled() || !BridgeRule.DIRECTION_SOURCE.equals(rule.getDirection())) {
                    continue;
                }
                String clientId = "bridge:" + def.getId();
                String target = TopicExpressionResolver.resolve(
                        rule.getTargetTopicExpr(), sourceTopic, clientId, def.getId(),
                        rule.getQos(), body);
                if (target == null) {
                    target = rule.getDefaultTargetTopic();
                }
                if (target == null || target.isBlank()) {
                    ctx.onFailure("targetTopicExpr resolved empty and no defaultTargetTopic");
                    continue;
                }
                boolean ok = ctx.publishToBroker(def, rule, target, rule.getQos(), rule.isRetain(), body);
                if (ok) {
                    anySuccess = true;
                    ctx.onSuccess();
                } else {
                    ctx.onFailure("publish to broker rejected (ACL or invalid topic), topic=" + target);
                }
            }
            if (anySuccess) {
                sourceChannel.basicAck(deliveryTag, false);
            } else {
                sourceChannel.basicNack(deliveryTag, false, true);
            }
        } catch (Exception e) {
            ctx.onFailure(e.getMessage());
            log.warn("[Bridge-RabbitMQ] handle delivery failed, bridgeId={}, routingKey={}",
                    def.getId(), routingKey, e);
            try {
                if (sourceChannel != null && sourceChannel.isOpen()) {
                    sourceChannel.basicNack(deliveryTag, false, true);
                }
            } catch (Exception ne) {
                log.warn("[Bridge-RabbitMQ] basicNack failed, bridgeId={}", def.getId(), ne);
            }
        }
    }

    @Override
    protected void doStop() {
        for (String tag : consumerTags) {
            try {
                if (sourceChannel != null && sourceChannel.isOpen()) {
                    sourceChannel.basicCancel(tag);
                }
            } catch (Exception e) {
                log.warn("[Bridge-RabbitMQ] basicCancel failed, tag={}", tag, e);
            }
        }
        consumerTags.clear();
        closeQuietly(sinkChannel, "sink channel");
        closeQuietly(sourceChannel, "source channel");
        closeQuietly(connection, "connection");
        sinkChannel = null;
        sourceChannel = null;
        connection = null;
    }

    @Override
    public void test(BridgeDefinition def, List<BridgeRule> rules) {
        ConnectionFactory factory = newFactory(def);
        try (Connection conn = factory.newConnection("jmqtt-bridge-test-" + def.getId());
             Channel ch = conn.createChannel()) {
            if (!conn.isOpen() || !ch.isOpen()) {
                throw new IllegalStateException("RabbitMQ connection is not valid");
            }
        } catch (IOException | TimeoutException e) {
            throw new IllegalStateException("RabbitMQ connection failed: " + e.getMessage(), e);
        }
    }

    private static ConnectionFactory newFactory(BridgeDefinition def) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(strConfig(def, "host", "localhost"));
        factory.setPort(intConfig(def, "port", 5672, 1, 65535));
        factory.setVirtualHost(strConfig(def, "virtualHost", "/"));
        factory.setUsername(strConfig(def, "username", "guest"));
        factory.setPassword(strConfig(def, "password", ""));
        factory.setConnectionTimeout(5000);
        factory.setHandshakeTimeout(5000);
        factory.setRequestedHeartbeat(30);
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(true);
        if ("true".equalsIgnoreCase(strConfig(def, "useSSL", "false"))) {
            try {
                factory.useSslProtocol();
            } catch (NoSuchAlgorithmException | KeyManagementException e) {
                throw new IllegalStateException("RabbitMQ SSL init failed", e);
            }
        }
        return factory;
    }

    private static String bindingKey(String exchangeType, String topicFilter) {
        if ("fanout".equalsIgnoreCase(exchangeType)) {
            return "";
        }
        if ("direct".equalsIgnoreCase(exchangeType)) {
            return topicFilter == null ? "" : topicFilter.trim();
        }
        return topicFilter == null ? "" : topicFilter.trim().replace('+', '*');
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    private static void closeQuietly(AutoCloseable closeable, String name) {
        if (closeable == null) return;
        try {
            closeable.close();
        } catch (Exception e) {
            log.warn("[Bridge-RabbitMQ] close {} failed: {}", name, e.getMessage());
        }
    }
}
