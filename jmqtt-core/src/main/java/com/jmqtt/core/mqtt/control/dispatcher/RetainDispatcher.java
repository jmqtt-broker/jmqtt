package com.jmqtt.core.mqtt.control.dispatcher;

import com.jmqtt.core.cluster.ClusterMessage;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.cluster.record.RetainMessageRecord;
import com.jmqtt.core.common.Control;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.store.MessageStore;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class RetainDispatcher implements Control {

    private static final int RETAIN_QUEUE_CAPACITY = 8192;
    private static final int RETAIN_BATCH_SIZE = 64;
    private static final long RETAIN_BATCH_WINDOW_MS = 50;

    private static final int QUERY_QUEUE_CAPACITY = 4096;
    private static final int QUERY_BATCH_SIZE = 128;
    private static final long QUERY_BATCH_WINDOW_MS = 50;

    private static volatile RetainDispatcher instance;

    private final MessageStore messageStore;
    private final MessageDispatcher messageDispatcher;

    private final LinkedBlockingQueue<RetainTask> retainQueue = new LinkedBlockingQueue<>(RETAIN_QUEUE_CAPACITY);
    private final LinkedBlockingQueue<RetainQueryTask> queryQueue = new LinkedBlockingQueue<>(QUERY_QUEUE_CAPACITY);
    private final AtomicBoolean retainRunning = new AtomicBoolean(false);
    private final AtomicBoolean queryRunning = new AtomicBoolean(false);
    private Thread retainThread;
    private Thread queryThread;

    public RetainDispatcher(MessageStore messageStore, MessageDispatcher messageDispatcher) {
        this.messageStore = messageStore;
        this.messageDispatcher = messageDispatcher;
    }

    public static void init(MessageStore messageStore, MessageDispatcher messageDispatcher) {
        if (instance != null) {
            return;
        }
        synchronized (RetainDispatcher.class) {
            if (instance == null) {
                instance = new RetainDispatcher(messageStore, messageDispatcher);
            }
        }
    }

    public static RetainDispatcher getInstance() {
        return instance;
    }

    public static boolean acceptStoreRetain(String topic, Message message) {
        if (instance == null) {
            log.warn("[RetainDispatcher] not initialized, fallback to direct store. topic={}", topic);
            return false;
        }
        return instance.offerStore(new RetainTask(RetainTaskType.STORE, topic, message));
    }

    public static boolean acceptClearRetain(String topic) {
        if (instance == null) {
            log.warn("[RetainDispatcher] not initialized, fallback to direct clear. topic={}", topic);
            return false;
        }
        return instance.offerStore(new RetainTask(RetainTaskType.CLEAR, topic, null));
    }

    public static boolean acceptRetainQuery(Subscription subscription, String subTopic) {
        if (instance == null) {
            log.warn("[RetainDispatcher] not initialized, fallback to synchronous query. topic={}", subTopic);
            return false;
        }
        return instance.offerQuery(new RetainQueryTask(subscription, subTopic));
    }

    private boolean offerStore(RetainTask task) {
        boolean success = retainQueue.offer(task);
        if (!success) {
            log.warn("[RetainDispatcher] store queue full (cap={}), fallback to sync. topic={}", RETAIN_QUEUE_CAPACITY, task.topic());
            processStoreSynchronous(task);
        }
        return success;
    }

    private boolean offerQuery(RetainQueryTask task) {
        boolean success = queryQueue.offer(task);
        if (!success) {
            log.warn("[RetainDispatcher] query queue full (cap={}), fallback to sync. subTopic={}", QUERY_QUEUE_CAPACITY, task.subTopic());
            processQuerySynchronous(task);
        }
        return success;
    }

    private void processStoreSynchronous(RetainTask task) {
        try {
            if (task.type() == RetainTaskType.STORE) {
                messageStore.storeRetainMessage(task.topic(), task.message());
            } else {
                messageStore.clearRetainMessage(task.topic());
            }
            JmqttCluster.broadcast(ClusterMessage.of(ClusterMessage.EventType.RETAIN,
                    RetainMessageRecord.of(task.topic(), task.message())));
        } catch (Exception e) {
            log.error("[RetainDispatcher] sync store fallback failed. topic={}, type={}", task.topic(), task.type(), e);
        }
    }

    private void processQuerySynchronous(RetainQueryTask task) {
        try {
            Collection<Message> retainList = messageStore.getRetainMsg(task.subTopic());
            if (!retainList.isEmpty()) {
                for (Message m : retainList) {
                    messageDispatcher.send(task.subscription(), m, true);
                }
            }
        } catch (Exception e) {
            log.error("[RetainDispatcher] sync query fallback failed. subTopic={}, clientId={}",
                    task.subTopic(), task.subscription().getClientId(), e);
        }
    }

    // ============ Retain Store Loop ============

    private void retainStoreLoop() {
        log.info("RetainDispatcher store thread started.");
        try {
            while (retainRunning.get()) {
                RetainTask first = retainQueue.take();
                List<RetainTask> batch = new ArrayList<>(RETAIN_BATCH_SIZE);
                batch.add(first);
                retainQueue.drainTo(batch, RETAIN_BATCH_SIZE - 1);

                RetainTask next = retainQueue.poll(RETAIN_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    retainQueue.drainTo(batch, RETAIN_BATCH_SIZE - batch.size());
                }

                processStoreBatch(batch);
            }
        } catch (InterruptedException e) {
            if (retainRunning.get()) {
                log.warn("RetainDispatcher store thread interrupted unexpectedly, restarting...");
                startStoreThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("RetainDispatcher store loop crashed, restarting...", t);
            if (retainRunning.get()) {
                startStoreThread();
            }
        }

        List<RetainTask> remaining = new ArrayList<>();
        retainQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("RetainDispatcher store thread exited, draining {} remaining items...", remaining.size());
            processStoreBatch(remaining);
        }
    }

    private void processStoreBatch(List<RetainTask> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long start = System.nanoTime();

        List<RetainMessageRecord> records = new ArrayList<>(batch.size());
        for (RetainTask task : batch) {
            try {
                if (task.type() == RetainTaskType.STORE) {
                    messageStore.storeRetainMessageLocalOnlyAsync(task.topic(), task.message());
                } else {
                    messageStore.clearRetainMessageLocalOnlyAsync(task.topic());
                }
                records.add(RetainMessageRecord.of(task.topic(), task.message()));
            } catch (Throwable t) {
                log.error("[RetainDispatcher] store task failed. topic={}, type={}", task.topic(), task.type(), t);
            }
        }

        if (!records.isEmpty()) {
            try {
                JmqttCluster.broadcast(ClusterMessage.of(ClusterMessage.EventType.RETAIN_BATCH, records));
            } catch (Throwable t) {
                log.error("[RetainDispatcher] batch broadcast failed for {} items", records.size(), t);
                for (RetainMessageRecord record : records) {
                    try {
                        JmqttCluster.broadcast(ClusterMessage.of(ClusterMessage.EventType.RETAIN, record));
                    } catch (Throwable ex) {
                        log.error("[RetainDispatcher] single-record fallback broadcast failed, topic={}", record.topic(), ex);
                    }
                }
            }
        }

        long elapsed = (System.nanoTime() - start) / 1_000_000;
        if (elapsed > 100) {
            log.warn("[RetainDispatcher] store batch slow: {}ms for {} items", elapsed, batch.size());
        }
    }

    // ============ Retain Query Loop ============

    private void retainQueryLoop() {
        log.info("RetainDispatcher query thread started.");
        try {
            while (queryRunning.get()) {
                RetainQueryTask first = queryQueue.take();
                List<RetainQueryTask> batch = new ArrayList<>(QUERY_BATCH_SIZE);
                batch.add(first);
                queryQueue.drainTo(batch, QUERY_BATCH_SIZE - 1);

                RetainQueryTask next = queryQueue.poll(QUERY_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    queryQueue.drainTo(batch, QUERY_BATCH_SIZE - batch.size());
                }

                processQueryBatch(batch);
            }
        } catch (InterruptedException e) {
            if (queryRunning.get()) {
                log.warn("RetainDispatcher query thread interrupted unexpectedly, restarting...");
                startQueryThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("RetainDispatcher query loop crashed, restarting...", t);
            if (queryRunning.get()) {
                startQueryThread();
            }
        }

        List<RetainQueryTask> remaining = new ArrayList<>();
        queryQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("RetainDispatcher query thread exited, draining {} remaining items...", remaining.size());
            processQueryBatch(remaining);
        }
    }

    private void processQueryBatch(List<RetainQueryTask> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        int totalRetainSent = 0;

        for (RetainQueryTask task : batch) {
            try {
                Collection<Message> retainList = messageStore.getRetainMsg(task.subTopic());
                if (!retainList.isEmpty()) {
                    for (Message m : retainList) {
                        messageDispatcher.send(task.subscription(), m, true);
                    }
                    totalRetainSent += retainList.size();
                }
            } catch (Throwable t) {
                log.error("[RetainDispatcher] query task failed. subTopic={}, clientId={}",
                        task.subTopic(), task.subscription().getClientId(), t);
            }
        }

        long elapsed = (System.nanoTime() - start) / 1_000_000;
        if (elapsed > 200) {
            log.warn("[RetainDispatcher] query batch slow: {}ms for {} tasks, {} retain messages sent",
                    elapsed, batch.size(), totalRetainSent);
        }
    }

    // ============ Lifecycle ============

    private void startStoreThread() {
        if (!retainRunning.compareAndSet(false, true)) {
            return;
        }
        retainThread = Thread.startVirtualThread(this::retainStoreLoop);
    }

    private void startQueryThread() {
        if (!queryRunning.compareAndSet(false, true)) {
            return;
        }
        queryThread = Thread.startVirtualThread(this::retainQueryLoop);
    }

    @Override
    public void start() {
        startStoreThread();
        startQueryThread();
        log.info("RetainDispatcher started (store + query).");
    }

    @Override
    public void stop() {
        if (retainRunning.compareAndSet(true, false)) {
            if (retainThread != null) {
                retainThread.interrupt();
            }
        }
        if (queryRunning.compareAndSet(true, false)) {
            if (queryThread != null) {
                queryThread.interrupt();
            }
        }
        try {
            Thread.sleep(100);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }

        List<RetainTask> remainingStore = new ArrayList<>();
        retainQueue.drainTo(remainingStore);
        if (!remainingStore.isEmpty()) {
            log.info("[RetainDispatcher] draining {} remaining store tasks.", remainingStore.size());
            processStoreBatch(remainingStore);
        }

        List<RetainQueryTask> remainingQuery = new ArrayList<>();
        queryQueue.drainTo(remainingQuery);
        if (!remainingQuery.isEmpty()) {
            log.info("[RetainDispatcher] draining {} remaining query tasks.", remainingQuery.size());
            processQueryBatch(remainingQuery);
        }

        log.info("RetainDispatcher stopped.");
    }

    private enum RetainTaskType {
        STORE, CLEAR
    }

    private record RetainTask(RetainTaskType type, String topic, Message message) {
    }

    private record RetainQueryTask(Subscription subscription, String subTopic) {
    }
}
