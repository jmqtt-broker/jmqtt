package com.jmqtt.core.mqtt.store;

import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.store.persist.DB;
import com.jmqtt.core.mqtt.store.persist.mapper.RetainMessageMapper;
import com.jmqtt.core.mqtt.store.persist.mapper.WillMessageMapper;
import com.jmqtt.core.mqtt.store.persist.po.RetainMessage;
import com.jmqtt.core.mqtt.store.persist.po.WillMessage;

import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;


public class LocalMessageStore implements MessageStore {

    @Override
    public boolean storeWillMessage(String clientId, Message message) {
        return DB.getInstance().operate(sqlSession -> {
            WillMessage willMessage = new WillMessage();
            willMessage.setClientId(clientId);
            willMessage.setContent(JSONUtil.toJsonStr(message));
            willMessage.setGmtCreate(message.getStoreTime());
            return sqlSession.getMapper(WillMessageMapper.class).insertOrUpdate(willMessage);
        });
    }

    @Override
    public boolean clearWillMessage(String clientId) {
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(WillMessageMapper.class).deleteById(clientId)
        ) > 0;
    }

    @Override
    public Message getWillMessage(String clientId) {
        WillMessage msg = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(WillMessageMapper.class).selectById(clientId)
        );
        return msg != null ? JSONUtil.toBean(msg.getContent(), Message.class) : null;
    }

    @Override
    public boolean storeRetainMessage(String topic, Message message) {
        return DB.getInstance().operate(sqlSession -> {
            RetainMessage retainMessage = new RetainMessage();
            retainMessage.setTopic(topic);
            retainMessage.setContent(JSONUtil.toJsonStr(message));
            return sqlSession.getMapper(RetainMessageMapper.class).insertOrUpdate(retainMessage);
        });
    }

    @Override
    public boolean clearRetainMessage(String topic) {
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(RetainMessageMapper.class).deleteById(topic)
        ) > 0;
    }

    @Override
    public Collection<Message> getAllRetainMsg() {
        List<RetainMessage> messageList = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(RetainMessageMapper.class).selectList(Wrappers.lambdaQuery(RetainMessage.class))
        );
        return messageList.stream().map(retainMessage ->
                JSONUtil.toBean(retainMessage.getContent(), Message.class)).collect(Collectors.toList());
    }

    @Override
    public Collection<Message> getRetainMsg(String topic) {
        List<RetainMessage> messageList = DB.getInstance().operate(sqlSession -> {
            RetainMessageMapper mapper = sqlSession.getMapper(RetainMessageMapper.class);
            if (topic.contains("+") || topic.contains("#")) {
                return mapper.selectList(Wrappers.lambdaQuery(RetainMessage.class).like(RetainMessage::getTopic, topic.replace("+", "%").replace("#", "%")));
            } else {
                RetainMessage msg = mapper.selectById(topic);
                if (msg != null) {
                    return List.of(msg);
                } else {
                    return List.of();
                }
            }
        });
        return messageList.stream().map(messageDo -> JSONUtil.toBean(messageDo.getContent(), Message.class)).collect(Collectors.toList());
    }
}
