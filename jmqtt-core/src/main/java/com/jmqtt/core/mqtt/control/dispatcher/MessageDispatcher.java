package com.jmqtt.core.mqtt.control.dispatcher;

import com.jmqtt.core.cluster.record.ClusterMessage;
import com.jmqtt.core.cluster.ClusterAclStore;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.cluster.record.ClusterMessageRecord;
import com.jmqtt.core.common.Control;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.ReceiveMaximumManager;
import com.jmqtt.core.mqtt.metrics.MessageMetricsCollector;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;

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
            // 优先复用发布时预匹配的有效订阅集合；取后立即摘除，避免随消息进入本地缓存或跨节点序列化。
            Object matched = message.removeHeader(MessageHeader.MATCHED_SUBSCRIPTIONS);
            Set<Subscription> subscriptions;
            if (matched instanceof Set<?> set) {
                subscriptions = (Set<Subscription>) set;
            } else {
                // 回退路径（重发、跨节点、延迟任务等未预匹配的场景）：现场匹配并过滤 noLocal
                subscriptions = subscriptionMatcher.match(topic, pubClientId);
                subscriptionMatcher.filterEffectiveSubscriptions(subscriptions, pubClientId);
            }
            // 无有效订阅者：直接丢弃，不再分发
            if (subscriptions.isEmpty()) {
                return;
            }
            int size = subscriptions.size();
            for (Subscription subscription : subscriptions) {
                String targetBrokerId = subscription.getBrokerId();
                if (JmqttContext.currentNodeName().equals(targetBrokerId)) {
                    if (size > 1) {
                        send(subscription, message.copy());
                    } else {
                        send(subscription, message);
                    }
                } else {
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
        // 下发侧二次校验：覆盖本地投递、跨节点 MESSAGE_DISPATCH 与保留消息推送
        if (ClusterAclStore.hasSubscribeRules()) {
            String topic = (String) message.getHeader(MessageHeader.TOPIC);
            String username = ClusterAclStore.resolveUsername(subClientId);
            if (!ClusterAclStore.isAllowedReadTopic(subClientId, username, topic)) {
                log.debug("[ACL] delivery blocked, clientId={}, topic={}", subClientId, topic);
                return;
            }
        }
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
                    if (message.alive() > 0) {
                        write(clientSession, subscription, message, isRetain);
                    } else {
                        log.warn("message expired. {}", message);
                        if (qos > 0) {
                            ReceiveMaximumManager.releaseOutbound(subClientId);
                            sessionStore.releaseOutboundMsg(subClientId, message.getMsgId());
                        }
                        if ((boolean) message.getHeader(MessageHeader.RETAIN)) {
                            String topic = (String) message.getHeader(MessageHeader.TOPIC);
                            messageStore.clearRetainMessage(topic);
                        }
                    }
                } else {
                    write(clientSession, subscription, message, isRetain);
                }
            } else {
                write(clientSession, subscription, message, isRetain);
            }
        } else {
            SessionState session = sessionStore.getSession(subscription.getClientId());
            if (session != null && SessionState.StateEnum.OFFLINE.equals(session.getState())) {
                storeOffline(subscription, message);
            }
        }
    }

    private void write(ClientSession session, Subscription subscription, Message message, boolean isRetain) {
        if (session.getCtx().channel().isActive()) {
            MqttPublishMessage publishMessage = MessageUtil.getPubMessage(message, false, subscription.getOption(), subscription.getClientId(), isRetain);
            int remainingLength = publishMessage.fixedHeader().remainingLength();
            if (session.isMqtt5() && checkPackageSize(session, remainingLength)) {
                log.warn("message size exceeds max package size. clientId: {}, remainingLength: {}", session.getClientId(), remainingLength);
                return;
            }
            int deliverQos = MessageUtil.getMinQos(
                    (int) message.getHeader(MessageHeader.QOS), subscription.getQos());
            String topic = (String) message.getHeader(MessageHeader.TOPIC);
            MessageMetricsCollector.getInstance().recordOutbound(
                    session.getClientId(), topic, deliverQos, MessageUtil.getTotalPacketSize(remainingLength));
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
        Integer maxPackageSize = (Integer) sessionStore.getClientProperty(clientId, MqttProperties.MAXIMUM_PACKET_SIZE);
        return maxPackageSize != null && MessageUtil.getTotalPacketSize(remainingLength) > maxPackageSize;
    }

    private void storeOffline(Subscription subscription, Message message) {
        MessageMetricsCollector.getInstance().recordOfflineEnqueued(subscription.getClientId());
        sessionStore.storeOfflineMsgLocalOnlyAsync(subscription.getClientId(), message, subscription.getOption());
    }

    public void pushRetainMessages(Subscription subscription, String subTopic) {
        Collection<Message> retains = messageStore.getRetainMsg(subTopic);
        if (retains != null) {
            for (Message retain : retains) {
                send(subscription, retain, true);
            }
        }
    }
}
