package com.jmqtt.core.cluster.handler;

import com.jmqtt.core.cluster.ClusterMessage;
import com.jmqtt.core.cluster.record.RetainMessageRecord;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.model.Message;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

@Slf4j
@Getter
public class RetainBatchMessageHandler implements ClusterMessageHandler<List<RetainMessageRecord>> {

    @Override
    public ClusterMessage.EventType getType() {
        return ClusterMessage.EventType.RETAIN_BATCH;
    }

    @Override
    public void handle(ClusterMessage<List<RetainMessageRecord>> msg) {
        List<RetainMessageRecord> records = msg.getPayload();
        if (records == null || records.isEmpty()) {
            return;
        }
        for (RetainMessageRecord record : records) {
            String topic = record.topic();
            Message message = record.message();
            try {
                if (message != null) {
                    JmqttContext.getMessageStore().storeRetainMessageLocalOnlyAsync(topic, message);
                } else {
                    JmqttContext.getMessageStore().clearRetainMessageLocalOnlyAsync(topic);
                }
            } catch (Throwable t) {
                log.error("Retain batch handler failed for topic={}", topic, t);
            }
        }
    }

    public static RetainBatchMessageHandler of() {
        return new RetainBatchMessageHandler();
    }

}
