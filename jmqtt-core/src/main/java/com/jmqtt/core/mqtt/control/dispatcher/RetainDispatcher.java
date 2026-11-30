package com.jmqtt.core.mqtt.control.dispatcher;

import com.jmqtt.core.cluster.ClusterMessage;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.cluster.record.RetainMessageRecord;
import com.jmqtt.core.common.Control;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.store.MessageStore;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class RetainDispatcher implements Control {

    private static final int RETAIN_QUEUE_CAPACITY = 8192;
    private static final int RETAIN_BATCH_SIZE = 64;
    private static final long RETAIN_BATCH_WINDOW_MS = 50;

    private static volatile RetainDispatcher instance;

    private final MessageStore messageStore;
    private final LinkedBlockingQueue<RetainTask> retainQueue = new LinkedBlockingQueue<>(RETAIN_QUEUE_CAPACITY);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread dispatchThread;

    public RetainDispatcher(MessageStore messageStore) {
        this.messageStore = messageStore;
    }

    public static void init(MessageStore messageStore) {
        if (instance != null) {
            return;
        }
        synchronized (RetainDispatcher.class) {
            if (instance == null) {
                instance = new RetainDispatcher(messageStore);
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
        return instance.offer(new RetainTask(RetainTaskType.STORE, topic, message));
    }

    public static boolean acceptClearRetain(String topic) {
        if (instance == null) {
            log.warn("[RetainDispatcher] not initialized, fallback to direct clear. topic={}", topic);
            return false;
        }
        return instance.offer(new RetainTask(RetainTaskType.CLEAR, topic, null));
    }

    private boolean offer(RetainTask task) {
        boolean success = retainQueue.offer(task);
        if (!success) {
            log.warn("[RetainDispatcher] queue full (cap={}), fallback to synchronous processing. topic={}, type={}",
                    RETAIN_QUEUE_CAPACITY, task.topic(), task.type());
            processSynchronous(task);
        }
        return success;
    }

    private void processSynchronous(RetainTask task) {
        try {
            if (task.type() == RetainTaskType.STORE) {
                messageStore.storeRetainMessage(task.topic(), task.message());
            } else {
                messageStore.clearRetainMessage(task.topic());
            }
            JmqttCluster.broadcast(ClusterMessage.of(ClusterMessage.EventType.RETAIN,
                    RetainMessageRecord.of(task.topic(), task.message())));
        } catch (Exception e) {
            log.error("[RetainDispatcher] synchronous fallback failed. topic={}, type={}", task.topic(), task.type(), e);
        }
    }

    private void dispatchLoop() {
        log.info("RetainDispatcher dispatch thread started.");
        try {
            while (running.get()) {
                RetainTask first = retainQueue.take();
                List<RetainTask> batch = new ArrayList<>(RETAIN_BATCH_SIZE);
                batch.add(first);
                retainQueue.drainTo(batch, RETAIN_BATCH_SIZE - 1);

                RetainTask next = retainQueue.poll(RETAIN_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    retainQueue.drainTo(batch, RETAIN_BATCH_SIZE - batch.size());
                }

                processBatch(batch);
            }
        } catch (InterruptedException e) {
            if (running.get()) {
                log.warn("RetainDispatcher dispatch thread interrupted unexpectedly, restarting...");
                start();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("RetainDispatcher dispatch loop crashed, restarting...", t);
            if (running.get()) {
                start();
            }
        }

        List<RetainTask> remaining = new ArrayList<>();
        retainQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("RetainDispatcher dispatch thread exited, draining remaining {} items...", remaining.size());
            processBatch(remaining);
        }
    }

    private void processBatch(List<RetainTask> batch) {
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
                log.error("[RetainDispatcher] failed to process task. topic={}, type={}", task.topic(), task.type(), t);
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
            log.warn("[RetainDispatcher] batch slow: {}ms for {} items", elapsed, batch.size());
        }
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        dispatchThread = Thread.startVirtualThread(this::dispatchLoop);
        log.info("RetainDispatcher started.");
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (dispatchThread != null) {
            dispatchThread.interrupt();
        }
        try {
            Thread.sleep(100);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        List<RetainTask> remaining = new ArrayList<>();
        retainQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("[RetainDispatcher] draining {} remaining tasks before shutdown.", remaining.size());
            processBatch(remaining);
        }
        log.info("RetainDispatcher stopped.");
    }

    private enum RetainTaskType {
        STORE, CLEAR
    }

    private record RetainTask(RetainTaskType type, String topic, Message message) {
    }
}
