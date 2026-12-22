package com.jmqtt.core.mqtt.subscribe;

import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SubscriptionOption;

import java.util.Collections;
import java.util.List;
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
     * 过滤掉对本次发布无效的订阅：noLocal=true 且订阅者就是发布者自己。
     * 预匹配与派发阶段共用，确保 ACK 判断与实际派发基于同一份有效订阅集合。
     */
    default void filterEffectiveSubscriptions(Set<Subscription> subscriptions, String pubClientId) {
        if (subscriptions == null || subscriptions.isEmpty()) {
            return;
        }
        subscriptions.removeIf(subscription -> {
            SubscriptionOption option = subscription.getOption();
            return option != null && Boolean.TRUE.equals(option.getNoLocal())
                    && subscription.getClientId().equals(pubClientId);
        });
    }

    /**
     * 发布消息的Topic与订阅的topic是否匹配
     * @param pubTopic  pubTopic
     * @param subTopic  subTopic
     * @return  return
     */
    boolean isMatch(String pubTopic,String subTopic);

    String getPubTopic(String subTopic);

    /**
     * 获取指定主题路径下的直接子节点快照，供控制台树形视图按层懒加载。
     * path 为空时返回根节点的直接子节点；实现应返回只读快照，避免暴露内部树对象。
     */
    default List<TopicNodeSnapshot> childrenOf(String path) {
        return Collections.emptyList();
    }
}
