package com.jmqtt.core.mqtt.control.dispatcher;

import cn.hutool.core.collection.CollUtil;
import com.jmqtt.core.cluster.ClusterAclStore;
import com.jmqtt.core.common.Control;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import com.jmqtt.core.mqtt.metrics.MessageMetricsCollector;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import lombok.extern.slf4j.Slf4j;

import java.util.Collection;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Function;

@Slf4j
public class ReSendDispatcher implements Control {

    private final Thread dispatcherThread;
    private final BlockingQueue<String> clients = new LinkedBlockingQueue<>();
    private final SessionStore sessionStore;
    private final MessageStore messageStore;

    private final ExecutorService sendMessageExecutor = Executors.newVirtualThreadPerTaskExecutor();

    private static final int QUEUE_HIGH_WATERMARK = 10000;

    public ReSendDispatcher(SessionStore sessionStore, MessageStore messageStore) {
        this.sessionStore = sessionStore;
        this.messageStore = messageStore;
        this.dispatcherThread = Thread.ofVirtual().unstarted(new DispatcherLoop());
        start();
    }

    public boolean put(String clientId) {
        if (clients.size() > QUEUE_HIGH_WATERMARK) {
            log.warn("ReSend message busy! client queue size = {}", clients.size());
            return false;
        }
        return clients.offer(clientId);
    }

    @Override
    public void start() {
        dispatcherThread.start();
    }

    @Override
    public void stop() {
        dispatcherThread.interrupt();
        sendMessageExecutor.shutdownNow();
    }

    public void dispatcherMessage(String clientId, Message message, Function<Message, MqttMessage> func) {
        ClientSession clientSession = ClientManager.getClient(clientId);
        if (clientSession == null) {
            log.warn("offline again, skip resend: {}", clientId);
            return;
        }
        MqttMessage mqttMessage = func.apply(message);
        if (mqttMessage instanceof MqttPublishMessage publishMessage) {
            MessageMetricsCollector.getInstance().recordResend(clientId,
                    MessageUtil.getTotalPacketSize(publishMessage.fixedHeader().remainingLength()));
        }
        clientSession.getCtx().writeAndFlush(mqttMessage).addListener(future -> {
            if (!future.isSuccess()) {
                log.warn("resend failed, clientId={}, msgId={}, cause={}",
                        clientId, message.getMsgId(), future.cause() != null ? future.cause().getMessage() : "unknown");
            }
        });
    }

    class ResendMessageTask implements Runnable {

        private final String clientId;

        ResendMessageTask(String clientId) {
            this.clientId = clientId;
        }

        @Override
        public void run() {
            try {
                resendAll();
            } catch (Exception e) {
                log.error("ReSendMessageService error, clientId={}", clientId, e);
            }
        }

        private void resendAll() {
            ClientSession clientSession = ClientManager.getClient(clientId);
            if (clientSession == null) {
                return;
            }

            Collection<Message> waitPubRecMsgs = sessionStore.getAllInboundMsg(clientId);
            if (CollUtil.isNotEmpty(waitPubRecMsgs)) {
                for (Message msg : waitPubRecMsgs) {
                    dispatcherMessage(clientId, msg, m -> MessageUtil.getPubReplyMessage(m.getMsgId(), MqttMessageType.PUBREC, Reason.SUCCESS.getReasonCode(), null, true));
                }
            }

            Collection<Message> outflowMsgs = sessionStore.getAllOutboundMsg(clientId);
            if (CollUtil.isNotEmpty(outflowMsgs)) {
                for (Message msg : outflowMsgs) {
                    dispatcherMessage(clientId, msg, m -> MessageUtil.getPubMessage(m, false));
                }
            }

            Collection<Integer> qos2MsgIds = sessionStore.getAllOutboundSecMsgId(clientId);
            if (CollUtil.isNotEmpty(qos2MsgIds)) {
                for (Integer msgId : qos2MsgIds) {
                    Message temp = new Message();
                    temp.setMsgId(msgId);
                    dispatcherMessage(clientId, temp, m ->
                            MessageUtil.getPubReplyMessage(msgId, MqttMessageType.PUBREL, Reason.SUCCESS.getReasonCode(), null, true));
                }
            }

            int offset = 0;
            int batchSize = 50;
            while (true) {
                Collection<Message> batch = sessionStore.getOfflineBatch(clientId, offset, batchSize);
                if (CollUtil.isEmpty(batch)) {
                    break;
                }
                for (Message off : batch) {
                    if (ClusterAclStore.hasSubscribeRules()) {
                        String topic = (String) off.getHeader(MessageHeader.TOPIC);
                        if (!ClusterAclStore.isAllowedReadTopic(clientId, clientSession.getUsername(), topic)) {
                            continue;
                        }
                    }
                    Object opt = off.getHeader("__sub_opt__");
                    SubscriptionOption subOption = opt instanceof SubscriptionOption ? (SubscriptionOption) opt : null;
                    dispatcherMessage(clientId, off, m ->
                            MessageUtil.getPubMessage(m, false, subOption, clientId, false));
                }
                if (batch.size() < batchSize) {
                    break;
                }
                offset += batchSize;
            }
            sessionStore.clearOfflineMsg(clientId);
        }
    }

    class DispatcherLoop implements Runnable {
        @Override
        public void run() {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    String clientId = clients.take();
                    sendMessageExecutor.submit(new ResendMessageTask(clientId));
                } catch (InterruptedException e) {
                    log.info("ReSendMessageService dispatcher interrupted", e);
                    break;
                } catch (Exception e) {
                    log.warn("ReSend dispatcher error", e);
                }
            }
        }
    }

}
