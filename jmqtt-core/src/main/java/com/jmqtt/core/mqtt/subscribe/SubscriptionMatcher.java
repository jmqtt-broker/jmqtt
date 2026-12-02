package com.jmqtt.core.mqtt.subscribe;

import com.jmqtt.core.mqtt.model.Subscription;

import java.util.Set;

/**
 * Subscription tree
 * 订阅树
 */
public interface SubscriptionMatcher {

    /**
     * add subscribe
     * @param subscription  subscription
     * @return true if this is a new subscription, false if already exists
     */
    boolean subscribe(Subscription subscription);

    boolean unSubscribe(String topic,String clientId);

    /**
     * 获取匹配该topic下的所有订阅者
     * @param topic     topic
     * @param clientId  clientId
     * @return  return
     */
    Set<Subscription> match(String topic, String clientId);

    /**
     * 仅获取共享订阅
     * @param topic     topic
     * @param clientId  clientId
     * @return  return
     */
    Set<Subscription> shareSubscription(String topic, String clientId);

    /**
     * 发布消息的Topic与订阅的topic是否匹配
     * @param pubTopic  pubTopic
     * @param subTopic  subTopic
     * @return  return
     */
    boolean isMatch(String pubTopic,String subTopic);

    String getPubTopic(String subTopic);
}
