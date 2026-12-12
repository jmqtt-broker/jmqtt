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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

@Slf4j
public class LocalMessageStore implements MessageStore {

    private static final int RETAIN_FLUSH_BATCH_SIZE = 50;
    private static final int RETAIN_FLUSH_QUEUE_CAPACITY = 4096;
    private static final long RETAIN_BATCH_WINDOW_MS = 50;

    private static final int WILL_FLUSH_BATCH_SIZE = 20;
    private static final int WILL_FLUSH_QUEUE_CAPACITY = 2048;
    private static final long WILL_BATCH_WINDOW_MS = 30;

    private final LinkedBlockingQueue<RetainFlushTask> retainFlushQueue = new LinkedBlockingQueue<>(RETAIN_FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean retainFlushRunning = new AtomicBoolean(false);
    private Thread retainFlushThread;

    private final LinkedBlockingQueue<WillFlushTask> willFlushQueue = new LinkedBlockingQueue<>(WILL_FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean willFlushRunning = new AtomicBoolean(false);
    private Thread willFlushThread;

    private final ConcurrentHashMap<String, Message> willCache = new ConcurrentHashMap<>();

    public LocalMessageStore() {
        startRetainFlushThread();
        startWillFlushThread();
    }

    private void startRetainFlushThread() {
        if (!retainFlushRunning.compareAndSet(false, true)) {
            return;
        }
        retainFlushThread = Thread.startVirtualThread(this::retainFlushLoop);
    }

    private void startWillFlushThread() {
        if (!willFlushRunning.compareAndSet(false, true)) {
            return;
        }
        willFlushThread = Thread.startVirtualThread(this::willFlushLoop);
    }

    private void retainFlushLoop() {
        log.debug("Retain message DB batch flush thread started.");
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
                log.warn("Retain DB batch flush thread interrupted unexpectedly, restarting...");
                startRetainFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("Retain DB batch flush loop crashed, restarting...", t);
            if (retainFlushRunning.get()) {
                startRetainFlushThread();
            }
        }
        List<RetainFlushTask> remaining = new ArrayList<>();
        retainFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Retain DB batch flush thread exited, draining remaining {} items...", remaining.size());
            retainFlushBatch(remaining);
        }
    }

    private void willFlushLoop() {
        log.debug("Will message DB batch flush thread started.");
        try {
            while (willFlushRunning.get()) {
                WillFlushTask first = willFlushQueue.take();
                List<WillFlushTask> batch = new ArrayList<>(WILL_FLUSH_BATCH_SIZE);
                batch.add(first);
                willFlushQueue.drainTo(batch, WILL_FLUSH_BATCH_SIZE - 1);
                WillFlushTask next = willFlushQueue.poll(WILL_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    willFlushQueue.drainTo(batch, WILL_FLUSH_BATCH_SIZE - batch.size());
                }
                willFlushBatch(batch);
            }
        } catch (InterruptedException e) {
            if (willFlushRunning.get()) {
                log.warn("Will DB batch flush thread interrupted unexpectedly, restarting...");
                startWillFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("Will DB batch flush loop crashed, restarting...", t);
            if (willFlushRunning.get()) {
                startWillFlushThread();
            }
        }
        List<WillFlushTask> remaining = new ArrayList<>();
        willFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Will DB batch flush thread exited, draining remaining {} items...", remaining.size());
            willFlushBatch(remaining);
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
                log.warn("Retain DB batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Throwable t) {
            log.error("Retain DB batch flush failed for {} items", batch.size(), t);
            for (RetainFlushTask task : batch) {
                try {
                    if (task.type() == RetainFlushTaskType.UPSERT) {
                        storeRetainMessage(task.topic(), task.message());
                    } else {
                        clearRetainMessage(task.topic());
                    }
                } catch (Throwable e) {
                    log.error("Single-item retain DB fallback failed, topic={}", task.topic(), e);
                }
            }
        }
    }

    private void willFlushBatch(List<WillFlushTask> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        try {
            DB.getInstance().batchOperate(sqlSession -> {
                WillMessageMapper mapper = sqlSession.getMapper(WillMessageMapper.class);
                for (WillFlushTask task : batch) {
                    if (task.type() == WillFlushTaskType.UPSERT) {
                        mapper.insertOrUpdate(buildWillPO(task.clientId(), task.message()));
                    } else {
                        mapper.deleteById(task.clientId());
                    }
                }
                return null;
            });
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            if (elapsed > 100) {
                log.warn("Will DB batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Throwable t) {
            log.error("Will DB batch flush failed for {} items", batch.size(), t);
            for (WillFlushTask task : batch) {
                try {
                    if (task.type() == WillFlushTaskType.UPSERT) {
                        storeWillMessage(task.message());
                    } else {
                        clearWillMessage(task.clientId());
                    }
                } catch (Throwable e) {
                    log.error("Single-item will DB fallback failed, clientId={}", task.clientId(), e);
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

    private WillMessage buildWillPO(String clientId, Message message) {
        WillMessage po = new WillMessage();
        po.setClientId(clientId);
        po.setContent(JSONUtil.toJsonStr(message));
        po.setGmtCreate(message.getStoreTime());
        return po;
    }

    public void drainAndFlushAll() {
        boolean retainStopped = !retainFlushRunning.compareAndSet(true, false);
        boolean willStopped = !willFlushRunning.compareAndSet(true, false);

        if (!retainStopped && retainFlushThread != null) {
            retainFlushThread.interrupt();
        }
        if (!willStopped && willFlushThread != null) {
            willFlushThread.interrupt();
        }
        try {
            Thread.sleep(100);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }

        List<RetainFlushTask> remainingRetain = new ArrayList<>();
        retainFlushQueue.drainTo(remainingRetain);
        if (!remainingRetain.isEmpty()) {
            log.info("Draining {} remaining retain tasks to DB before shutdown.", remainingRetain.size());
            retainFlushBatch(remainingRetain);
        }

        List<WillFlushTask> remainingWill = new ArrayList<>();
        willFlushQueue.drainTo(remainingWill);
        if (!remainingWill.isEmpty()) {
            log.info("Draining {} remaining will tasks to DB before shutdown.", remainingWill.size());
            willFlushBatch(remainingWill);
        }

        log.info("MessageStore flush queues drained, shutdown complete.");
    }

    @Override
    public boolean storeWillMessage(Message message) {
        boolean result = DB.getInstance().operate(sqlSession -> {
            WillMessage willMessage = buildWillPO(message.getClientId(), message);
            return sqlSession.getMapper(WillMessageMapper.class).insertOrUpdate(willMessage);
        });
        if (result) {
            willCache.put(message.getClientId(), message);
        }
        return result;
    }

    @Override
    public void storeWillMessageLocalOnlyAsync(Message message) {
        willCache.put(message.getClientId(), message);
        if (!willFlushQueue.offer(new WillFlushTask(WillFlushTaskType.UPSERT, message.getClientId(), message))) {
            log.warn("Will flush queue full, fallback to synchronous store. clientId={}", message.getClientId());
            storeWillMessage(message);
        }
    }

    @Override
    public boolean clearWillMessage(String clientId) {
        boolean result = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(WillMessageMapper.class).deleteById(clientId)
        ) > 0;
        if (result) {
            willCache.remove(clientId);
        }
        return result;
    }

    @Override
    public void clearWillMessageLocalOnlyAsync(String clientId) {
        willCache.remove(clientId);
        if (!willFlushQueue.offer(new WillFlushTask(WillFlushTaskType.DELETE, clientId, null))) {
            log.warn("Will flush queue full, fallback to synchronous clear. clientId={}", clientId);
            clearWillMessage(clientId);
        }
    }

    @Override
    public Message getWillMessage(String clientId) {
        Message cached = willCache.get(clientId);
        if (cached != null) {
            return cached;
        }
        WillMessage msg = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(WillMessageMapper.class).selectById(clientId)
        );
        Message result = msg != null ? JSONUtil.toBean(msg.getContent(), Message.class) : null;
        if (result != null) {
            willCache.put(clientId, result);
        }
        return result;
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

    private enum WillFlushTaskType {
        UPSERT, DELETE
    }

    private record WillFlushTask(WillFlushTaskType type, String clientId, Message message) {
    }
}
