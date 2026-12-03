
package com.jmqtt.core.mqtt.store;

import cn.hutool.core.bean.BeanUtil;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.mqtt.store.persist.po.OfflineMessage;
import com.jmqtt.core.mqtt.store.persist.po.Session;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.mqtt.timer.TimerType;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import com.jmqtt.core.netty.session.ClientManager;
import io.netty.handler.codec.mqtt.MqttVersion;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

public interface SessionStore {

    SessionState getSession(String clientId);

    List<Session> getSessionList(Collection<String> clientIds);

    boolean storeSession(SessionState sessionState);

    default boolean storeSessionLocalOnly(SessionState sessionState) {
        throw new UnsupportedOperationException();
    }

    default boolean storeSessionLocalOnlyAsync(SessionState sessionState) {
        return storeSessionLocalOnly(sessionState);
    }

    default void clearSession(String clientId, boolean cleanStart) {
        SessionState session = getSession(clientId);
        long onlineTime = session.getOnlineTime() != null ? session.getOnlineTime() : 0L;
        long cur = System.currentTimeMillis();
        if (SessionState.StateEnum.ONLINE.equals(session.getState()) && (onlineTime > 0 && cur < onlineTime)) {
            return;
        }
        Integer version = session.getVersion();
        if (version != null && version == MqttVersion.MQTT_5.protocolLevel() && cleanStart) {
            TimerUtil.cancel(TimerType.SESSION.name() + "_" + clientId);
            TimerUtil.cancel(TimerType.WILL.name() + "_" + clientId);
        }
        SessionState update = new SessionState(clientId, SessionState.StateEnum.NEVER_CONNECTED);
        BeanUtil.copyProperties(session, update);
        if (cleanStart) {
            clearLocalSessionCache(clientId);
            clearOfflineMsgLocalOnlyAsync(clientId);
            clearSubscriptionAndSubTree(clientId);
            update.setState(SessionState.StateEnum.NEVER_CONNECTED);
            releaseInboundMsg(clientId, null);
            releaseOutboundMsg(clientId, null);
            releaseOutboundSecMsgId(clientId, null);
            if (JmqttCluster.isClusterEnabled()) {
                JmqttCluster.removeSession(clientId);
            }
        } else {
            update.setState(SessionState.StateEnum.OFFLINE);
        }
        storeSession(update);
        ClientManager.removeClient(clientId);
    }

    default void clearLocalSessionCache(String clientId) {

    }

    /**
     * 保存订阅
     *
     * @param subscription subscription
     * @return return
     */
    boolean storeSubscription(Subscription subscription);

    default boolean storeSubscriptionLocalOnlyAsync(Subscription subscription) {
        return storeSubscription(subscription);
    }

    default boolean delSubscriptionLocalOnlyAsync(String clientId, String topic) {
        return delSubscription(clientId, topic);
    }

    /**
     * 移除订阅
     *
     * @param clientId clientId
     * @param topic    topic
     * @return return
     */
    boolean delSubscription(String clientId, String topic);

    /**
     * 清除某个Client的所有
     *
     * @param clientId clientId
     * @return return
     */
    boolean clearSubscription(String clientId);

    default void clearSubscriptionAndSubTree(String clientId) {
        Set<Subscription> subscriptions = getSubscriptions(clientId);
        if (!subscriptions.isEmpty()) {
            subscriptions.forEach(s -> getSubscriptionMatcher().unSubscribe(s.getTopic(), clientId));
        }
        clearSubscription(clientId);
        JmqttCluster.clearSubscriptionsOfClient(clientId);
    }

    SubscriptionMatcher getSubscriptionMatcher();

    /**
     * 获取该clientId的所有的订阅关系
     *
     * @param clientId clientId
     * @return return
     */
    Set<Subscription> getSubscriptions(String clientId);

    Set<Subscription> getAllSubscription();

    Subscription getOneSubscription(String clientId, String topic);

    /**
     * 缓存入栈消息qos 2 publish
     *
     * @param clientId clientId
     * @param message  message
     * @return return
     */
    boolean cacheInboundMsg(String clientId, Message message);

    boolean existInboundMsg(String clientId, Integer msgId);

    /**
     * 获取并删除接收到的qos2消息-入栈消息
     *
     * @param clientId clientId
     * @param msgId    msgId
     * @return return
     */
    Message releaseInboundMsg(String clientId, Integer msgId);

    /**
     * 获取所有的入栈消息
     *
     * @param clientId clientId
     * @return return
     */
    Collection<Message> getAllInboundMsg(String clientId);

    /**
     * 缓存出栈消息-分发给客户端的qos1, 2消息
     *
     * @param clientId clientId
     * @param message  message
     * @return return
     */
    boolean cacheOutboundMsg(String clientId, Message message);

    /**
     * 获取所有的出栈消息
     *
     * @param clientId clientId
     * @return return
     */
    Collection<Message> getAllOutboundMsg(String clientId);

    /**
     * 获取并删除发送的出栈消息
     *
     * @param clientId clientId
     * @param msgId    msgId
     * @return return
     */
    Message releaseOutboundMsg(String clientId, Integer msgId);

    /**
     * 出栈qos2第二阶段，缓存msgId
     *
     * @param clientId clientId
     * @param msgId    msgId
     * @return return
     */
    boolean cacheOutboundSecMsgId(String clientId, int msgId);

    /**
     * 出栈qos2第二阶段，释放msgId
     * 返回false时说明msgId不存在，异常情况
     *
     * @param clientId clientId
     * @param msgId    msgId
     * @return return
     */
    boolean releaseOutboundSecMsgId(String clientId, Integer msgId);

    /**
     * 获取所有的信息，进行发送
     *
     * @param clientId clientId
     * @return return
     */
    List<Integer> getAllOutboundSecMsgId(String clientId);

    /**
     * 缓存离线消息
     *
     * @param clientId clientId
     * @param message  message
     * @return return
     */
    boolean storeOfflineMsg(String clientId, Message message, SubscriptionOption option);

    default boolean storeOfflineMsgLocalOnlyAsync(String clientId, Message message, SubscriptionOption option) {
        return storeOfflineMsg(clientId, message, option);
    }

    Collection<OfflineMessage> getOfflineBatch(String clientId, int offset, int limit);

    boolean clearOfflineMsg(String clientId);

    default boolean clearOfflineMsgLocalOnlyAsync(String clientId) {
        return clearOfflineMsg(clientId);
    }

    /**
     * 获取某个客户端的某个连接属性
     *
     * @param clientId   clientId
     * @param propertyId propertyId
     * @return return
     */
    default Object getClientProperty(String clientId, Integer propertyId) {
        SessionState session = getSession(clientId);
        Map<Integer, Object> propertyMap = session.getPropertyMap();
        return propertyMap != null ? propertyMap.get(propertyId) : null;
    }

}
