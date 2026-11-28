package com.jmqtt.core.mqtt.store;

import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.store.persist.DB;
import com.jmqtt.core.mqtt.store.persist.mapper.RetainMessageMapper;
import com.jmqtt.core.mqtt.store.persist.mapper.WillMessageMapper;
import com.jmqtt.core.mqtt.store.persist.po.RetainMessage;
import com.jmqtt.core.mqtt.store.persist.po.WillMessage;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

@Slf4j
public class LocalMessageStore implements MessageStore {

    private static final int RETAIN_FLUSH_BATCH_SIZE = 50;
    private static final int RETAIN_FLUSH_QUEUE_CAPACITY = 4096;
    private static final long RETAIN_BATCH_WINDOW_MS = 50;

    private final LinkedBlockingQueue<RetainFlushTask> retainFlushQueue = new LinkedBlockingQueue<>(RETAIN_FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean retainFlushRunning = new AtomicBoolean(false);
    private Thread retainFlushThread;

    public LocalMessageStore() {
        startRetainFlushThread();
    }

    private void startRetainFlushThread() {
        if (!retainFlushRunning.compareAndSet(false, true)) {
            return;
        }
        retainFlushThread = Thread.startVirtualThread(this::retainFlushLoop);
    }

    private void retainFlushLoop() {
        log.info("Retain message H2 batch flush thread started.");
        try {
            while (retainFlushRunning.get()) {
                RetainFlushTask first = retainFlushQueue.take();
                List<RetainFlushTask> batch = new ArrayList<>(RETAIN_FLUSH_BATCH_SIZE);
                batch.add(first);
                retainFlushQueue.drainTo(batch, RETAIN_FLUSH_BATCH_SIZE - 1);
                RetainFlushTask next = retainFlushQueue.poll(RETAIN_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    retainFlushQueue.drainTo(batch, RETAIN_FLUSH_BATCH_SIZE - batch.size());
                }
                retainFlushBatch(batch);
            }
        } catch (InterruptedException e) {
            if (retainFlushRunning.get()) {
                log.warn("Retain H2 batch flush thread interrupted unexpectedly, restarting...");
                startRetainFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("Retain H2 batch flush loop crashed, restarting...", t);
            if (retainFlushRunning.get()) {
                startRetainFlushThread();
            }
        }
        List<RetainFlushTask> remaining = new ArrayList<>();
        retainFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Retain H2 batch flush thread exited, draining remaining {} items...", remaining.size());
            retainFlushBatch(remaining);
        }
    }

    private void retainFlushBatch(List<RetainFlushTask> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        try {
            DB.getInstance().batchOperate(sqlSession -> {
                RetainMessageMapper mapper = sqlSession.getMapper(RetainMessageMapper.class);
                for (RetainFlushTask task : batch) {
                    if (task.type() == RetainFlushTaskType.UPSERT) {
                        mapper.insertOrUpdate(buildRetainPO(task.topic(), task.message()));
                    } else {
                        mapper.deleteById(task.topic());
                    }
                }
                return null;
            });
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            if (elapsed > 100) {
                log.warn("Retain H2 batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Throwable t) {
            log.error("Retain H2 batch flush failed for {} items", batch.size(), t);
            for (RetainFlushTask task : batch) {
                try {
                    if (task.type() == RetainFlushTaskType.UPSERT) {
                        storeRetainMessage(task.topic(), task.message());
                    } else {
                        clearRetainMessage(task.topic());
                    }
                } catch (Throwable e) {
                    log.error("Single-item retain H2 fallback failed, topic={}", task.topic(), e);
                }
            }
        }
    }

    private RetainMessage buildRetainPO(String topic, Message message) {
        RetainMessage po = new RetainMessage();
        po.setTopic(topic);
        po.setContent(JSONUtil.toJsonStr(message));
        return po;
    }

    public void drainAndFlushAll() {
        if (!retainFlushRunning.compareAndSet(true, false)) {
            return;
        }
        if (retainFlushThread != null) {
            retainFlushThread.interrupt();
        }
        try {
            Thread.sleep(100);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        List<RetainFlushTask> remaining = new ArrayList<>();
        retainFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Draining {} remaining retain tasks to H2 before shutdown.", remaining.size());
            retainFlushBatch(remaining);
        }
        log.info("Retain flush queue drained, shutdown complete.");
    }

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
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(RetainMessageMapper.class).insertOrUpdate(buildRetainPO(topic, message))
        );
    }

    @Override
    public boolean clearRetainMessage(String topic) {
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(RetainMessageMapper.class).deleteById(topic)
        ) > 0;
    }

    @Override
    public void storeRetainMessageLocalOnlyAsync(String topic, Message message) {
        if (!retainFlushQueue.offer(new RetainFlushTask(RetainFlushTaskType.UPSERT, topic, message))) {
            log.warn("Retain flush queue full, fallback to synchronous store. topic={}", topic);
            storeRetainMessage(topic, message);
        }
    }

    @Override
    public void clearRetainMessageLocalOnlyAsync(String topic) {
        if (!retainFlushQueue.offer(new RetainFlushTask(RetainFlushTaskType.DELETE, topic, null))) {
            log.warn("Retain flush queue full, fallback to synchronous clear. topic={}", topic);
            clearRetainMessage(topic);
        }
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

    private enum RetainFlushTaskType {
        UPSERT, DELETE
    }

    private record RetainFlushTask(RetainFlushTaskType type, String topic, Message message) {
    }
}
