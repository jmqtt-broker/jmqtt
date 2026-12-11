package com.jmqtt.core.mqtt.control.handler;

import com.jmqtt.core.cluster.ClusterConfig;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.common.JmqttConst;
import com.jmqtt.core.exception.BrokerException;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.control.dispatcher.RetainDispatcher;
import com.jmqtt.core.mqtt.helper.MessageUtil;
import com.jmqtt.core.mqtt.helper.Reason;
import com.jmqtt.core.mqtt.model.SubTopic;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;

@Slf4j
public class Mqtt_3_4_subscription implements SubscriptionHandler {

    protected final SubscriptionMatcher subscriptionMatcher;
    protected final JmqttAuth jmqttAuth;
    protected final MessageStore messageStore;
    protected final SessionStore sessionStore;
    protected final MessageDispatcher messageDispatcher;
    protected final BrokerConfig brokerConfig;
    protected final ClusterConfig clusterConfig;

    public Mqtt_3_4_subscription(JmqttAuth jmqttAuth,
                                 BrokerConfig brokerConfig,
                                 ClusterConfig clusterConfig,
                                 MessageStore messageStore,
                                 SessionStore sessionStore,
                                 SubscriptionMatcher subscriptionMatcher,
                                 MessageDispatcher messageDispatcher) {
        this.brokerConfig = brokerConfig;
        this.clusterConfig = clusterConfig;
        this.jmqttAuth = jmqttAuth;
        this.messageStore = messageStore;
        this.sessionStore = sessionStore;
        this.subscriptionMatcher = subscriptionMatcher;
        this.messageDispatcher = messageDispatcher;
    }

    @Override
    public void handleSubscription(ClientSession clientSession, List<SubTopic> subTopics, MqttMessageIdAndPropertiesVariableHeader variableHeader) {
        String clientId = clientSession.getClientId();
        for (SubTopic t : subTopics) {
            if (!brokerConfig.getSharedSubscriptionAvailable() && t.getTopicName().startsWith(JmqttConst.SHARE_IDENTIFIERS)) {
                log.warn("shared subscriptions not supported, clientId: {}", clientId);
                throw BrokerException.of(Reason.SHARED_SUBSCRIPTIONS_NOT_SUPPORTED);
            }
            if (!brokerConfig.getWildcardSubscriptionAvailable() && (t.getTopicName().contains(JmqttConst.WILDCARD_SINGLE) ||
                    t.getTopicName().contains(JmqttConst.WILDCARD_MULTY))) {
                log.warn("wildcard subscriptions not supported, clientId: {}", clientId);
                throw BrokerException.of(Reason.WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED);
            }
        }
        List<Integer> qosList = getTopicQos(subTopics);
        MqttMessage subAckMessage = MessageUtil.getSubAckMessage(variableHeader.messageId(), qosList);
        clientSession.getCtx().writeAndFlush(subAckMessage).addListener(future -> {
            if (future.isDone()) {
                subscribe(clientSession, subTopics, variableHeader);
            }
        });
    }

    @Override
    public List<SubTopic> getTopics(List<MqttTopicSubscription> subscriptions, MqttMessageIdAndPropertiesVariableHeader variableHeader) {
        List<SubTopic> topicList = new ArrayList<>(subscriptions.size());
        for (MqttTopicSubscription subscription : subscriptions) {
            SubTopic topic = new SubTopic(subscription.topicFilter(), subscription.qualityOfService().value());
            topicList.add(topic);
        }
        return topicList;
    }

    private List<Integer> getTopicQos(List<SubTopic> topics) {
        List<Integer> qosList = new ArrayList<>(topics.size());
        for (SubTopic topic : topics) {
            qosList.add(Math.min(topic.getQos(), brokerConfig.getMaximumQos()));
        }
        return qosList;
    }

    protected void subscribe(ClientSession clientSession, List<SubTopic> subTopics, MqttMessageIdAndPropertiesVariableHeader variableHeader) {
        String clientId = clientSession.getClientId();
        for (SubTopic topic : subTopics) {
            String subTopic = topic.getTopicName();
            Subscription subscription = new Subscription(clusterConfig.getCurrentNodeName(), clientId, subTopic, topic.getQos(), null);
            this.subscriptionMatcher.subscribe(subscription);
            this.sessionStore.storeSubscriptionLocalOnlyAsync(subscription);
            JmqttCluster.putSubscription(clientId, subscription);
            RetainDispatcher.acceptRetainQuery(subscription, subTopic);
            log.debug("subscribe topic success, clientId: {}, topic: {}.", clientId, subTopic);
        }
    }

}
