package com.jmqtt.core.netty.event;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.helper.ReceiveMaximumManager;
import com.jmqtt.core.mqtt.helper.TopicAliasManager;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.MessageHeader;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.timer.TimerType;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import com.jmqtt.core.netty.helper.ChannelUtil;
import com.jmqtt.core.netty.session.ClientManager;
import com.jmqtt.core.netty.session.ClientSession;
import io.netty.channel.Channel;
import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;

@Slf4j
public class DefaultChannelEventListener implements ChannelEventListener {

    private final SessionStore sessionStore;

    private final MessageStore messageStore;

    private final MessageDispatcher messageDispatcher;

    public DefaultChannelEventListener(SessionStore sessionStore, MessageStore messageStore, MessageDispatcher messageDispatcher) {
        this.sessionStore = sessionStore;
        this.messageStore = messageStore;
        this.messageDispatcher = messageDispatcher;
    }

    @Override
    public void onChannelException(String remoteAddr, Channel channel) {
        String clientId = ChannelUtil.getClientId(channel);
        log.warn("onChannelException, remoteAddr:[{}],ClientId:{{}}", remoteAddr, clientId);
    }

    @Override
    public void onChannelClose(String remoteAddr, Channel channel) {
        log.debug("onChannelClose, remoteAddr:[{}],Channel:{{}}", remoteAddr, channel.toString());
        String clientId = ChannelUtil.getClientId(channel);
        if (StrUtil.isNotEmpty(clientId)) {
            ClientSession session = ClientManager.getClient(clientId);
            if (session != null) {
                offlineSession(session);
                if (session.normalDisconnection()) {
                    // 收到DISCONNECT报文而断开的连接属于正常断开，不发送遗嘱消息，仅异常断开的连接发送遗嘱消息
                    if (session.publishWill()) {
                        // 正常断开连接，但是收到的DISCONNECT中ReasonCode为0x04，表示客户端希望即使是正常断开也需要发布遗嘱
                        publishWill(session);
                    } else {
                        messageStore.clearWillAndWillRetain(clientId);
                    }
                } else {
                    // 未收到DISCONNECT报文，异常断开，发布遗嘱消息
                    publishWill(session);
                }
                ClientManager.removeClient(clientId);
                if (session.isMqtt5()) {
                    TopicAliasManager.clear(clientId);
                    ReceiveMaximumManager.destroyInbound(clientId);
                    ReceiveMaximumManager.destroyOutbound(clientId);
                }
            }
        }
    }

    private void publishWill(ClientSession session) {
        String clientId = session.getClientId();
        Message willMessage = messageStore.getWillMessage(clientId);
        if (willMessage != null) {
            Map<Integer, Object> properties = willMessage.getProperties();
            int willDelay = 0;
            if (properties != null && !properties.isEmpty()) {
                Integer delay = (Integer) properties.get(MqttProperties.WILL_DELAY_INTERVAL);
                willDelay = delay != null ? delay : 0;
            }
            if (session.isMqtt5() && willDelay > 0) {
                TimerUtil.add(TimerType.WILL.name() + "_" + clientId, TimerType.WILL, willDelay, JSONUtil.toJsonStr(willMessage));
            } else {
                messageDispatcher.accept(willMessage);
                Boolean retain = (Boolean) willMessage.getHeader(MessageHeader.RETAIN);
                if (retain != null && retain) {
                    messageStore.retainHandle(willMessage);
                }
                messageStore.clearWillMessage(clientId);
            }
        }
    }

    private void offlineSession(ClientSession clientSession) {
        String clientId = clientSession.getClientId();
        // 会话已被管理端强制删除时，不再写回 OFFLINE/NEVER_CONNECTED，避免复活幽灵会话
        try {
            if (JmqttCluster.getSession(clientId) == null) {
                log.debug("skip offlineSession: session already removed, clientId={}", clientId);
                return;
            }
        } catch (Exception e) {
            log.debug("check session before offlineSession failed, clientId={}", clientId, e);
        }
        long now = System.currentTimeMillis();
        if (clientSession.isCleanStart()) {
            // cleanStart=true：断开即过期，先记录离线/过期时间，clearSession 会保留这些字段并置为 NEVER_CONNECTED
            SessionState session = sessionStore.getSession(clientId);
            if (session != null) {
                session.setOfflineTime(now);
                session.setExpireTime(now);
                sessionStore.storeSession(session);
            }
            sessionStore.clearSession(clientId, true);
        } else {
            int timeoutSec = clientSession.timeoutSecond();
            TimerUtil.add(TimerType.SESSION.name() + "_" + clientId, TimerType.SESSION, timeoutSec, clientId);
            SessionState session = sessionStore.getSession(clientId);
            session.setState(SessionState.StateEnum.OFFLINE);
            session.setOfflineTime(now);
            session.setExpireTime(timeoutSec > 0 ? now + timeoutSec * 1000L : now);
            sessionStore.storeSession(session);
        }
    }

}
