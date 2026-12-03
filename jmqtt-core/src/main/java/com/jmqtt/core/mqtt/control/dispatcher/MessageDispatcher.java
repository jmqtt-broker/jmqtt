package com.jmqtt.core.mqtt.control.dispatcher;

import cn.hutool.json.JSONUtil;
import com.jmqtt.core.cluster.ClusterMessage;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.cluster.record.ClusterMessageRecord;
import com.jmqtt.core.cluster.record.RetainMessageRecord;
import com.jmqtt.core.common.Control;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.ReceiveMaximumManager;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionState;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;

/**
 * 消息分发
 */
@Slf4j
public class MessageDispatcher implements Control {

    private final Thread pollThread;
    private final ExecutorService messageExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private static final BlockingQueue<Message> messageQueue = new LinkedBlockingQueue<>(100000);
    private final SubscriptionMatcher subscriptionMatcher;
    private final SessionStore sessionStore;
    private final MessageStore messageStore;

    public MessageDispatcher(SessionStore sessionStore,
                             MessageStore messageStore,
                             SubscriptionMatcher subscriptionMatcher) {
        this.subscriptionMatcher = subscriptionMatcher;
        this.sessionStore = sessionStore;
        this.messageStore = messageStore;
        this.pollThread = Thread.ofVirtual().unstarted(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    List<Message> firstBatch = new ArrayList<>(16);
                    firstBatch.add(messageQueue.take());
                    messageQueue.drainTo(firstBatch, 15);
                    this.messageExecutor.submit(new DispatcherTask(firstBatch));
                    Message next = messageQueue.poll(1000, TimeUnit.MILLISECONDS);
                    if (next != null) {
                        List<Message> batch = new ArrayList<>(16);
                        batch.add(next);
                        for (int i = 0; i < 15; i++) {
                            next = messageQueue.poll();
                            if (next != null) {
                                batch.add(next);
                            }
                        }
                        this.messageExecutor.submit(new DispatcherTask(batch));
                    }
                } catch (InterruptedException e) {
                    log.info("MessageDispatcher interrupted.");
                    break;
                } catch (Exception e) {
                    log.error("MessageDispatcher error: ", e);
                }
            }
        });
    }

    public boolean accept(Message message) {
        boolean success = messageQueue.offer(message);
        if (!success) {
            log.warn("[MessageDispatcher] -> the dispatcher message queue is full, downgrade to synchronous processing.");
            handleRoute(message);
        }
        return success;
    }

    @Override
    public void start() {
        this.pollThread.start();
        log.info("MessageDispatcher started.");
    }

    @Override
    public void stop() {
        this.pollThread.interrupt();
        this.messageExecutor.shutdown();
        log.info("MessageDispatcher stoped.");
    }

    class DispatcherTask implements Runnable {

        private final List<Message> messages;

        public DispatcherTask(List<Message> messages) {
            this.messages = messages;
        }

        @Override
        public void run() {
            for (Message message : messages) {
                handleRoute(message);
            }
        }
    }

    private void handleRoute(Message message) {
        try {
            String pubClientId = message.getClientId();
            String topic = (String) message.getHeader(MessageHeader.TOPIC);
            Set<Subscription> subscriptions = subscriptionMatcher.match(topic, pubClientId);
            int size = subscriptions.size();
            for (Subscription subscription : subscriptions) {
                SubscriptionOption option = subscription.getOption();
                if (option != null && Boolean.TRUE.equals(option.getNoLocal())
                        && subscription.getClientId().equals(pubClientId)) {
                    continue;
                }
                String targetBrokerId = subscription.getBrokerId();
                if (JmqttContext.currentNodeName().equals(targetBrokerId)) {
                    if (size > 1) {
                        send(subscription, message.copy());
                    } else {
                        send(subscription, message);
                    }
                } else {
                    // 订阅topic的client不在当前broker，需要把消息发送给目标所在的broker，由目标broker进行发送
                    JmqttCluster.unicast(targetBrokerId, ClusterMessage.of(ClusterMessage.EventType.MESSAGE_DISPATCH, ClusterMessageRecord.of(message, subscription, Boolean.FALSE)));
                }
            }
        } catch (Exception ex) {
            log.warn("dispatcher message failure.", ex);
        }
    }

    public void send(Subscription subscription, Message message) {
        send(subscription, message, false);
    }

    public void send(Subscription subscription, Message message, boolean isRetain) {
        String subClientId = subscription.getClientId();
        if (ClientManager.containsClient(subClientId)) {
            ClientSession clientSession = ClientManager.getClient(subClientId);
            boolean mqtt5 = clientSession.isMqtt5();
            int qos = MessageUtil.getMinQos((int) message.getHeader(MessageHeader.QOS), subscription.getQos());
            int messageId = clientSession.generateMessageId();

            if (qos > 0) {
                if (mqtt5) {
                    if (ReceiveMaximumManager.acquireOutbound(subscription.getClientId(), subscription, message)) {
                        message.putHeader(MessageHeader.QOS, qos);
                        message.setMsgId(messageId);
                    } else {
                        return;
                    }
                }
                sessionStore.cacheOutboundMsg(subClientId, message);
            }
            if (mqtt5) {
                if (message.validity()) {
                    // 该消息具有时效性，需要判断是否过期
                    if (message.alive() > 0) {
                        write(clientSession, subscription, message, isRetain);
                    } else {
                        log.warn("message expired. {}", JSONUtil.toJsonStr(message));
                        if (qos > 0) {
                            // 释放配额
                            ReceiveMaximumManager.releaseOutbound(subClientId);
                            sessionStore.releaseOutboundMsg(subClientId, message.getMsgId());
                        }
                        if ((boolean) message.getHeader(MessageHeader.RETAIN)) {
                            String topic = (String) message.getHeader(MessageHeader.TOPIC);
                            if (!RetainDispatcher.acceptClearRetain(topic)) {
                                messageStore.clearRetainMessage(topic);
                                JmqttCluster.broadcast(ClusterMessage.of(ClusterMessage.EventType.RETAIN, RetainMessageRecord.of(topic, null)));
                            }
                        }
                    }
                } else {
                    Object remainingLength = message.getHeader(MessageHeader.REMAINING_LENGTH);
                    if (remainingLength != null && checkPackageSize(clientSession, (int) remainingLength)) {
                        // 消息大小超过client声明的最大包大小，不能发送，直接丢弃
                        log.warn("message size exceeds max package size. clientId: {}, remainingLength: {}", subClientId, remainingLength);
                        return;
                    }
                    // 消息未设置过期间隔，发送
                    write(clientSession, subscription, message, isRetain);
                }
            } else {
                // 不是mqtt5客户端，直接发送
                write(clientSession, subscription, message, isRetain);
            }
        } else {
            SessionState session = sessionStore.getSession(subscription.getClientId());
            if (SessionState.StateEnum.OFFLINE.equals(session.getState())) {
                storeOffline(subscription, message);
            }
        }
    }

    private void write(ClientSession session, Subscription subscription, Message message, boolean isRetain) {
        if (session.getCtx().channel().isActive()) {
            MqttPublishMessage publishMessage = MessageUtil.getPubMessage(message, false, subscription.getOption(), subscription.getClientId(), isRetain);
            session.getCtx().writeAndFlush(publishMessage).addListener(future -> {
                if (future.isDone() && subscription.getQos() > 0 && session.isMqtt5()) {
                    ReceiveMaximumManager.releaseOutbound(session.getClientId());
                }
            });
        } else {
            if (!session.isCleanStart()) {
                storeOffline(subscription, message);
            }
            if (subscription.getQos() > 0 && session.isMqtt5()) {
                ReceiveMaximumManager.releaseOutbound(subscription.getClientId());
            }
        }
    }

    private boolean checkPackageSize(ClientSession clientSession, int remainingLength) {
        String clientId = clientSession.getClientId();
        Integer maxPackageSize = (Integer) sessionStore.getClientProperty(clientId, MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value());
        return maxPackageSize != null && MessageUtil.getTotalPacketSize(remainingLength) > maxPackageSize;
    }

    private void storeOffline(Subscription subscription, Message message) {
        sessionStore.storeOfflineMsgLocalOnlyAsync(subscription.getClientId(), message, subscription.getOption());
    }

}
