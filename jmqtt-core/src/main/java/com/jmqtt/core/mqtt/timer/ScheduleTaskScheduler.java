package com.jmqtt.core.mqtt.timer;

import com.jmqtt.core.common.Control;
import com.jmqtt.core.mqtt.store.persist.DB;
import com.jmqtt.core.mqtt.store.persist.po.ScheduleTask;
import com.jmqtt.core.mqtt.store.persist.mapper.ScheduleTaskMapper;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ScheduleTaskScheduler implements Control {

    private static final int FLUSH_BATCH_SIZE = 100;
    private static final int FLUSH_QUEUE_CAPACITY = 16384;
    private static final long FLUSH_BATCH_WINDOW_MS = 50;

    private final HashedWheelTimer wheelTimer;

    private final ScheduleTaskStorage storage;

    private final Map<String, Timeout> timeouts = new ConcurrentHashMap<>();

    private final Map<String, TaskHandler> handlers = new ConcurrentHashMap<>();

    private final AtomicBoolean started = new AtomicBoolean(false);

    private final BlockingQueue<ScheduleTask> flushQueue = new LinkedBlockingQueue<>(FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean flushRunning = new AtomicBoolean(false);
    private Thread flushThread;

    public ScheduleTaskScheduler() {
        this(new LocalDBScheduleTaskStorage());
    }

    public ScheduleTaskScheduler(ScheduleTaskStorage storage) {
        this.storage = storage;
        this.wheelTimer = new HashedWheelTimer(r -> Thread.ofVirtual().unstarted(r), 150, TimeUnit.MILLISECONDS, 512);
    }

    public void registerHandler(TimerType type, TaskHandler handler) {
        handlers.put(type.name(), handler);
    }

    public void unregisterHandler(TimerType type) {
        handlers.remove(type.name());
    }

    @Override
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        log.debug("ScheduleTaskScheduler starting...");
        wheelTimer.start();
        startFlushThread();
        reload();
        log.debug("ScheduleTaskScheduler started.");
    }

    private void startFlushThread() {
        if (!flushRunning.compareAndSet(false, true)) {
            return;
        }
        flushThread = Thread.startVirtualThread(this::flushLoop);
        log.debug("ScheduleTask DB flush thread started, batchSize={}, queueCapacity={}",
                FLUSH_BATCH_SIZE, FLUSH_QUEUE_CAPACITY);
    }

    @Override
    public void stop() {
        if (!started.compareAndSet(true, false)) {
            return;
        }
        if (flushRunning.compareAndSet(true, false)) {
            if (flushThread != null) {
                flushThread.interrupt();
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            List<ScheduleTask> remaining = new ArrayList<>();
            flushQueue.drainTo(remaining);
            if (!remaining.isEmpty()) {
                log.info("Draining {} remaining schedule tasks to DB before shutdown.", remaining.size());
                flushBatch(remaining);
            }
        }
        wheelTimer.stop();
        timeouts.clear();
        log.info("ScheduleTaskScheduler stopped.");
    }

    public void reload() {
        log.debug("ScheduleTaskScheduler reloading tasks from storage...");
        storage.loadAll().forEach(this::scheduleFromStorage);
        log.debug("ScheduleTaskScheduler reloaded, active tasks: {}", timeouts.size());
    }

    private void scheduleFromStorage(ScheduleTask task) {
        long now = System.currentTimeMillis() / 1000L;
        if (task.getExpireAt() <= now) {
            if (task.getExec() != null && task.getExec() == 1) {
                dispatchTask(task);
            } else {
                storage.remove(task.getTimerId());
            }
            return;
        }
        long delayMs = (task.getExpireAt() - now) * 1000L;
        schedule(task, delayMs);
    }

    public void create(String timerId, TimerType type, long delaySec, String data, boolean cycle, int cycleExecSec) {
        long expireAt = System.currentTimeMillis() / 1000L + delaySec;
        ScheduleTask task = ScheduleTask.builder()
                .timerId(timerId)
                .type(type.name())
                .expireAt(expireAt)
                .expire(cycle ? (long) cycleExecSec : delaySec)
                .data(data)
                .cycle(cycle ? 1 : 0)
                .exec(0)
                .build();
        asyncSave(task, delaySec);
    }

    public void create(String timerId, TimerType type, long delaySec, String data) {
        create(timerId, type, delaySec, data, false, 0);
    }

    private void asyncSave(ScheduleTask task, long delaySec) {
        if (!flushRunning.get()) {
            storage.save(task);
            schedule(task, delaySec * 1000L);
            return;
        }
        if (flushQueue.offer(task)) {
            schedule(task, delaySec * 1000L);
            return;
        }
        log.warn("ScheduleTask flush queue full ({}), fallback to sync save, timerId={}",
                FLUSH_QUEUE_CAPACITY, task.getTimerId());
        storage.save(task);
        schedule(task, delaySec * 1000L);
    }

    public void cancel(String timerId) {
        Timeout timeout = timeouts.remove(timerId);
        if (timeout != null) {
            timeout.cancel();
            storage.remove(timerId);
            log.debug("Schedule task canceled: timerId={}", timerId);
        }
    }

    public boolean exists(String timerId) {
        return timeouts.containsKey(timerId);
    }

    public void reschedule(String timerId, long newDelaySec) {
        Timeout old = timeouts.remove(timerId);
        if (old != null) {
            old.cancel();
        }
        ScheduleTask task = storage.get(timerId);
        if (task != null) {
            long newExpireAt = System.currentTimeMillis() / 1000L + newDelaySec;
            task.setExpireAt(newExpireAt);
            task.setExpire(newDelaySec);
            storage.save(task);
            schedule(task, newDelaySec * 1000L);
        }
    }

    private void schedule(ScheduleTask task, long delayMs) {
        TimerTask timerTask = timeout -> {
            timeouts.remove(task.getTimerId());
            if (timeout.isCancelled()) {
                return;
            }
            dispatchTask(task);
            if (task.getCycle() != null && task.getCycle() == 1) {
                long nextExpireAt = System.currentTimeMillis() / 1000L + task.getExpire();
                task.setExpireAt(nextExpireAt);
                storage.save(task);
                schedule(task, task.getExpire() * 1000L);
            } else {
                storage.remove(task.getTimerId());
            }
        };

        Timeout timeout = wheelTimer.newTimeout(timerTask,
                Math.max(delayMs, 100L), TimeUnit.MILLISECONDS);
        timeouts.put(task.getTimerId(), timeout);
        log.debug("Schedule task added: timerId={}, type={}, delayMs={}, cycle={}",
                task.getTimerId(), task.getType(), delayMs, task.getCycle());
    }

    private void dispatchTask(ScheduleTask task) {
        TaskHandler handler = handlers.get(task.getType());
        if (handler == null) {
            log.warn("No handler registered for schedule task type: {}, timerId={}",
                    task.getType(), task.getTimerId());
            return;
        }
        try {
            handler.handle(task);
        } catch (Exception e) {
            log.error("Schedule task execution error: timerId={}, type={}",
                    task.getTimerId(), task.getType(), e);
        }
    }

    public int activeTaskCount() {
        return timeouts.size();
    }

    private void flushLoop() {
        log.debug("ScheduleTask DB batch flush thread started.");
        try {
            while (flushRunning.get()) {
                ScheduleTask first = flushQueue.take();
                List<ScheduleTask> batch = new ArrayList<>(FLUSH_BATCH_SIZE);
                batch.add(first);
                flushQueue.drainTo(batch, FLUSH_BATCH_SIZE - 1);
                ScheduleTask next = flushQueue.poll(FLUSH_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    flushQueue.drainTo(batch, FLUSH_BATCH_SIZE - batch.size());
                }
                flushBatch(batch);
            }
        } catch (InterruptedException e) {
            if (flushRunning.get()) {
                log.warn("ScheduleTask DB flush thread interrupted unexpectedly, restarting...");
                startFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("ScheduleTask DB flush loop crashed, restarting...", t);
            if (flushRunning.get()) {
                startFlushThread();
            }
        }
    }

    private void flushBatch(List<ScheduleTask> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        try {
            DB.getInstance().batchOperate(sqlSession -> {
                ScheduleTaskMapper mapper = sqlSession.getMapper(ScheduleTaskMapper.class);
                for (ScheduleTask task : batch) {
                    mapper.insertOrUpdate(task);
                }
                return null;
            });
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            if (elapsed > 100) {
                log.warn("ScheduleTask DB batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Exception e) {
            log.error("ScheduleTask DB batch flush failed, falling back to sync save for {} items", batch.size(), e);
            for (ScheduleTask task : batch) {
                try {
                    storage.save(task);
                } catch (Exception ex) {
                    log.error("ScheduleTask sync save failed: timerId={}", task.getTimerId(), ex);
                }
            }
        }
    }
}
