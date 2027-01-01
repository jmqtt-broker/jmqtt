package com.jmqtt.boot.starter.bridge.driver;

import com.jmqtt.boot.starter.bridge.AbstractBridgeDriver;
import com.jmqtt.boot.starter.bridge.BridgeContext;
import com.jmqtt.boot.starter.bridge.TopicExpressionResolver;
import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.core.mqtt.bridge.PublishEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Kafka 桥接驱动：Sink 与 Source 双向支持，全部由 starter 管理 */
@Slf4j
public class KafkaBridgeDriver extends AbstractBridgeDriver {

    /** 实例级后缀：区分重建前后的 consumer，避免新旧实例 client.id 混淆 */
    private final String instanceId = UUID.randomUUID().toString().substring(0, 8);

    private KafkaProducer<String, byte[]> producer;
    private KafkaConsumer<String, byte[]> consumer;
    private Thread consumerThread;

    @Override
    protected void doStart(BridgeDefinition def, List<BridgeRule> rules, BridgeContext ctx) {
        boolean hasSink = false;
        Set<String> sourceTopics = new HashSet<>();
        for (BridgeRule rule : rules) {
            if (!rule.isEnabled()) continue;
            if (BridgeRule.DIRECTION_SINK.equals(rule.getDirection())) {
                hasSink = true;
            } else if (BridgeRule.DIRECTION_SOURCE.equals(rule.getDirection())
                    && rule.getTopicFilter() != null && !rule.getTopicFilter().isBlank()) {
                sourceTopics.add(rule.getTopicFilter().trim());
            }
        }
        if (hasSink) {
            this.producer = new KafkaProducer<>(producerProps(def, instanceId));
        }
        if (!sourceTopics.isEmpty()) {
            String groupId = strConfig(def, "groupId", "jmqtt-bridge-" + def.getId());
            this.consumer = new KafkaConsumer<>(consumerProps(def, groupId, instanceId));
            consumer.subscribe(sourceTopics);
            this.consumerThread = Thread.ofVirtual()
                    .name("jmqtt-bridge-source-" + def.getId())
                    .unstarted(this::consumeLoop);
            consumerThread.start();
        }
    }

    @Override
    protected void deliver(BridgeRule rule, PublishEvent event) throws Exception {
        if (producer == null) {
            throw new IllegalStateException("Kafka producer not initialized");
        }
        String target = rule.getTargetTopic();
        if (target == null || target.isBlank()) {
            throw new IllegalStateException("Kafka target topic is blank");
        }
        String key = event.getTopic();
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(target, key, event.copyPayload());
        record.headers().add(new RecordHeader("jmqtt_topic",
                event.getTopic() == null ? new byte[0] : event.getTopic().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("jmqtt_client_id",
                event.getClientId() == null ? new byte[0] : event.getClientId().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("jmqtt_qos", String.valueOf(event.getQos()).getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("jmqtt_retain",
                String.valueOf(event.isRetain()).getBytes(StandardCharsets.UTF_8)));
        producer.send(record).get(10, TimeUnit.SECONDS);
    }

    private void consumeLoop() {
        long pollTimeoutMs = longConfig(def, "pollTimeoutMs", 500L, 50L, 5000L);
        while (running.get() && !Thread.currentThread().isInterrupted() && consumer != null) {
            try {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(pollTimeoutMs));
                for (ConsumerRecord<String, byte[]> record : records) {
                    if (!running.get()) break;
                    for (BridgeRule rule : rules) {
                        if (!rule.isEnabled() || !BridgeRule.DIRECTION_SOURCE.equals(rule.getDirection())
                                || !rule.getTopicFilter().equals(record.topic())) {
                            continue;
                        }
                        String clientId = "bridge:" + def.getId();
                        String target = TopicExpressionResolver.resolve(
                                rule.getTargetTopicExpr(), record.topic(), clientId, def.getId(),
                                rule.getQos(), record.value());
                        if (target == null) {
                            target = rule.getDefaultTargetTopic();
                        }
                        if (target == null || target.isBlank()) {
                            ctx.onFailure("targetTopicExpr resolved empty and no defaultTargetTopic");
                            continue;
                        }
                        boolean ok = ctx.publishToBroker(def, rule, target, rule.getQos(),
                                rule.isRetain(), record.value());
                        if (ok) {
                            ctx.onSuccess();
                            Map<TopicPartition, OffsetAndMetadata> offset = Map.of(
                                    new TopicPartition(record.topic(), record.partition()),
                                    new OffsetAndMetadata(record.offset() + 1));
                            consumer.commitSync(offset);
                        } else {
                            ctx.onFailure("publish to broker rejected (ACL or invalid topic), topic=" + target);
                        }
                    }
                }
            } catch (org.apache.kafka.common.errors.WakeupException e) {
                break;
            } catch (Exception e) {
                if (Thread.currentThread().isInterrupted()) {
                    Thread.currentThread().interrupt();
                    break;
                }
                ctx.onFailure(e.getMessage());
                status.set("ERROR");
                log.warn("[Bridge-Kafka] consume failed, bridgeId={}", def.getId(), e);
                try {
                    Thread.sleep(Math.max(500L, longConfig(def, "retryBackoffMs", 1000L, 100L, 30_000L)));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    @Override
    protected void doStop() {
        KafkaConsumer<String, byte[]> oldConsumer = this.consumer;
        Thread oldThread = this.consumerThread;
        // 必须与新 consumer 建立严格先后顺序：先唤醒并等待消费线程退出（停止 poll/心跳），
        // 再 close 发送 LeaveGroup 释放分区，否则新旧 consumer 会同时留在同一消费组，
        // 旧 consumer 持有旧规则快照继续消费，新规则的 consumer 被分到空分区。
        if (oldConsumer != null) {
            oldConsumer.wakeup();
        }
        if (oldThread != null) {
            oldThread.interrupt();
            try {
                oldThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (oldThread.isAlive() && oldConsumer != null) {
                oldConsumer.wakeup();
            }
            this.consumerThread = null;
        }
        if (producer != null) {
            try {
                producer.close(Duration.ofSeconds(2));
            } catch (Exception e) {
                log.warn("[Bridge-Kafka] close producer failed", e);
            }
            producer = null;
        }
        if (oldConsumer != null) {
            try {
                oldConsumer.close(Duration.ofSeconds(5));
            } catch (Exception e) {
                log.warn("[Bridge-Kafka] close consumer failed", e);
            }
            this.consumer = null;
        }
    }

    @Override
    public void test(BridgeDefinition def, List<BridgeRule> rules) {
        Properties props = producerProps(def, instanceId);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000");
        try (KafkaProducer<String, byte[]> p = new KafkaProducer<>(props)) {
            List<String> checkTopics = new ArrayList<>();
            for (BridgeRule rule : rules) {
                if (rule.getTargetTopic() != null && !rule.getTargetTopic().isBlank()) {
                    checkTopics.add(rule.getTargetTopic());
                } else if (rule.getTopicFilter() != null && !rule.getTopicFilter().isBlank()) {
                    checkTopics.add(rule.getTopicFilter());
                }
            }
            p.partitionsFor(checkTopics.isEmpty() ? "__jmqtt_bridge_probe" : checkTopics.get(0));
        }
    }

    private static Properties producerProps(BridgeDefinition def, String instanceId) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, strConfig(def, "bootstrapServers", ""));
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, strConfig(def, "acks", "1"));
        p.put(ProducerConfig.RETRIES_CONFIG, strConfig(def, "retries", "3"));
        p.put(ProducerConfig.LINGER_MS_CONFIG, strConfig(def, "lingerMs", "5"));
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "jmqtt-bridge-" + def.getId() + "-" + instanceId);
        applySecurity(p, def);
        return p;
    }

    private static Properties consumerProps(BridgeDefinition def, String groupId, String instanceId) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, strConfig(def, "bootstrapServers", ""));
        p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        String offsetReset = strConfig(def, "autoOffsetReset", "latest");
        if (!"latest".equals(offsetReset) && !"earliest".equals(offsetReset) && !"none".equals(offsetReset)) {
            offsetReset = "latest";
        }
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetReset);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "jmqtt-bridge-" + def.getId() + "-" + instanceId);
        applySecurity(p, def);
        return p;
    }

    private static void applySecurity(Properties p, BridgeDefinition def) {
        String protocol = strConfig(def, "securityProtocol", "PLAINTEXT");
        p.put("security.protocol", protocol);
        if (protocol.startsWith("SASL_")) {
            String mechanism = strConfig(def, "saslMechanism", "PLAIN");
            p.put("sasl.mechanism", mechanism);
            if ("PLAIN".equalsIgnoreCase(mechanism)) {
                String user = strConfig(def, "username", "").replace("\\", "\\\\").replace("\"", "\\\"");
                String pwd = strConfig(def, "password", "").replace("\\", "\\\\").replace("\"", "\\\"");
                p.put("sasl.jaas.config",
                        "org.apache.kafka.common.security.plain.PlainLoginModule required username=\""
                                + user + "\" password=\"" + pwd + "\";");
            }
        }
    }
}
