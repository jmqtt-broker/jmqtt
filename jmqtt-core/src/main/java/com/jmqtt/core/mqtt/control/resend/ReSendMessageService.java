package com.jmqtt.core.mqtt.control.resend;

import cn.hutool.core.collection.CollUtil;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import lombok.extern.slf4j.Slf4j;

import java.util.Collection;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ReSendMessageService {

    private final Thread dispatcherThread;
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private final BlockingQueue<String> clients = new LinkedBlockingQueue<>();
    private final SessionStore sessionStore;
    private final MessageStore messageStore;

    private final ExecutorService sendMessageExecutor = Executors.newVirtualThreadPerTaskExecutor();

    private static final int QUEUE_HIGH_WATERMARK = 10000;

    public ReSendMessageService(SessionStore sessionStore, MessageStore messageStore) {
        this.sessionStore = sessionStore;
        this.messageStore = messageStore;
        this.dispatcherThread = new Thread(new DispatcherLoop(), "ReSendMessageService-Dispatcher");
        this.dispatcherThread.setDaemon(true);
    }

    public boolean put(String clientId) {
        if (clients.size() > QUEUE_HIGH_WATERMARK) {
            log.warn("ReSend message busy! client queue size = {}", clients.size());
            return false;
        }
        return clients.offer(clientId);
    }

    public void wakeUp() {
        dispatcherThread.interrupt();
    }

    public void start() {
        dispatcherThread.start();
    }

    public void stop() {
        if (stopped.compareAndSet(false, true)) {
            dispatcherThread.interrupt();
            sendMessageExecutor.shutdownNow();
        }
    }

    public boolean dispatcherMessage(String clientId, Message message, java.util.function.Function<Message, MqttMessage> func) {
        ClientSession clientSession = ClientManager.getClient(clientId);
        if (clientSession == null) {
            log.warn("offline again: {}", clientId);
            return false;
        }
        MqttMessage mqttMessage = func.apply(message);
        return clientSession.getCtx().writeAndFlush(mqttMessage).isSuccess();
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
                    if (!dispatcherMessage(clientId, msg, m -> MessageUtil.getPubReplyMessage(m.getMsgId(), MqttMessageType.PUBREC, (byte) 0x00, null, true))) {
                        log.warn("resend inbound PUBREC failed, clientId={}, msgId={}", clientId, msg.getMsgId());
                    }
                }
            }

            Collection<Message> outflowMsgs = sessionStore.getAllOutboundMsg(clientId);
            if (CollUtil.isNotEmpty(outflowMsgs)) {
                for (Message msg : outflowMsgs) {
                    if (!dispatcherMessage(clientId, msg, m -> MessageUtil.getPubMessage(m, false))) {
                        log.warn("resend outbound PUBLISH failed, clientId={}, msgId={}", clientId, msg.getMsgId());
                    }
                }
            }

            Collection<Integer> qos2MsgIds = sessionStore.getAllOutboundSecMsgId(clientId);
            if (CollUtil.isNotEmpty(qos2MsgIds)) {
                for (Integer msgId : qos2MsgIds) {
                    Message temp = new Message();
                    temp.setMsgId(msgId);
                    if (!dispatcherMessage(clientId, temp, m ->
                            MessageUtil.getPubReplyMessage(msgId, MqttMessageType.PUBREL, (byte) 0x00, null, true))) {
                        log.warn("resend QoS2 PUBREL failed, clientId={}, msgId={}", clientId, msgId);
                    }
                }
            }

            Collection<Message> offlineMsgs = sessionStore.getAllOfflineMsg(clientId);
            if (CollUtil.isNotEmpty(offlineMsgs)) {
                for (Message msg : offlineMsgs) {
                    if (!dispatcherMessage(clientId, msg, m -> MessageUtil.getPubMessage(m, false))) {
                        log.warn("resend offline PUBLISH failed, clientId={}, msgId={}", clientId, msg.getMsgId());
                    }
                }
                sessionStore.clearOfflineMsg(clientId);
            }
        }
    }

    class DispatcherLoop implements Runnable {
        @Override
        public void run() {
            while (!stopped.get()) {
                try {
                    String clientId = clients.poll(500, TimeUnit.MILLISECONDS);
                    if (clientId == null) {
                        continue;
                    }
                    sendMessageExecutor.submit(new ResendMessageTask(clientId));
                } catch (InterruptedException e) {
                    if (stopped.get()) {
                        break;
                    }
                } catch (Exception e) {
                    log.error("ReSend dispatcher error", e);
                }
            }
        }
    }

}
