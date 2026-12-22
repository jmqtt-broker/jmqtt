package com.jmqtt.core.mqtt.timer;

import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.common.Control;
import com.jmqtt.core.mqtt.JmqttContext;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ScheduleTaskScheduler implements Control {

    private final HashedWheelTimer wheelTimer;

    private final ScheduleTaskStorage storage;

    private final Map<String, Timeout> timeouts = new ConcurrentHashMap<>();

    private final Map<String, TaskHandler> handlers = new ConcurrentHashMap<>();

    private final AtomicBoolean started = new AtomicBoolean(false);

    /** 正在 dispatch 的 timerId，防止 failover 假死窗口内同一任务被重复执行 */
    private final Set<String> dispatching = ConcurrentHashMap.newKeySet();

    /** 本地 Timeout 数量软上限，超过时告警提示可能积压；不拒绝调度，避免丢任务 */
    private static final int TIMEOUT_WARN_THRESHOLD = 100_000;
    private final AtomicBoolean timeoutOverflowWarned = new AtomicBoolean(false);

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
        reload();
        log.debug("ScheduleTaskScheduler started.");
    }

    @Override
    public void stop() {
        if (!started.compareAndSet(true, false)) {
            return;
        }
        // 先逐个 cancel 再 clear，不依赖 wheelTimer.stop() 兜底
        for (Timeout timeout : timeouts.values()) {
            timeout.cancel();
        }
        timeouts.clear();
        wheelTimer.stop();
        log.info("ScheduleTaskScheduler stopped.");
    }

    public void reload() {
        log.debug("ScheduleTaskScheduler reloading tasks from storage...");
        String self = JmqttContext.currentNodeName();
        Set<String> alive = JmqttCluster.aliveBrokerIds();
        for (ScheduleTask task : storage.loadAll()) {
            String owner = task.getOwnerBrokerId();
            if (self.equals(owner)) {
                // 自己的任务：正常调度（含过期补执行）
                scheduleFromStorage(task);
            } else if (owner == null || !alive.contains(owner)) {
                // 孤儿任务（owner 为空或已离线）：CAS 抢占，抢到才调度。
                // 多节点同时 reload 时靠 storage.claimOwner 的原子性保证只有一个成功。
                if (storage.claimOwner(task.getTimerId(), owner, self)) {
                    log.info("[TaskOwnership] claimed orphan task {} (old owner={}), timerId={}",
                            task.getType(), owner, task.getTimerId());
                    task.setOwnerBrokerId(self);
                    scheduleFromStorage(task);
                }
            }
            // 其他存活节点的任务：跳过，不调度（避免重复执行）
        }
        log.debug("ScheduleTaskScheduler reloaded, active tasks: {}", timeouts.size());
    }

    private void scheduleFromStorage(ScheduleTask task) {
        long now = System.currentTimeMillis() / 1000L;
        if (task.getExpireAt() <= now) {
            // 过期任务一律补执行：WILL 遗嘱、DELAY_PUB 延迟消息、SESSION 清理都不能丢。
            // 原逻辑 exec!=1 就 remove，但 exec 从未被置 1，导致宕机期间过期的任务静默丢失。
            dispatchTask(task);
            if (task.getCycle() == null || task.getCycle() != 1) {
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
                .ownerBrokerId(JmqttContext.currentNodeName())
                .build();
        storage.save(task);
        schedule(task, delaySec * 1000L);
    }

    public void create(String timerId, TimerType type, long delaySec, String data) {
        create(timerId, type, delaySec, data, false, 0);
    }

    public void cancel(String timerId) {
        // 先读任务类型：DELAY_PUB 任务被 cancel（handler 不会执行）需释放配额
        ScheduleTask task = storage.get(timerId);
        // 先删缓存：CQ 的 REMOVED 事件会让所有节点清本地 Timeout（跨节点 cancel 的关键）。
        // 不能只在本地 timeouts.remove——owner 节点若不是调用方，本地根本没有这个 Timeout。
        storage.remove(timerId);
        Timeout removed = timeouts.remove(timerId);
        if (removed != null) {
            removed.cancel();
        }
        // 幂等释放 DELAY_PUB 配额：取消可能来自非 owner 节点（控制台连到 B，任务 owner 是 A），
        // 此时本节点没有本地 Timeout；releaseDelayPubQuotaOnce 按 timerId 去重，
        // 与 handler 执行路径重复调用也只会 decrement 一次，避免跨节点删除导致配额泄漏。
        if (task != null && TimerType.DELAY_PUB.name().equals(task.getType())) {
            TimerUtil.releaseDelayPubQuotaOnce(timerId);
        }
        log.debug("Schedule task canceled: timerId={}", timerId);
    }

    /** 只清本节点的 Timeout，不碰缓存。供 CQ 的 REMOVED 事件回调使用。 */
    public void cancelLocal(String timerId) {
        Timeout timeout = timeouts.remove(timerId);
        if (timeout != null) {
            timeout.cancel();
        }
    }

    /**
     * CQ 事件驱动的本地调度入口：只有 owner 是本节点、且本节点尚未调度时才 schedule。
     * 供 owner 宕机抢占后，新 owner 通过 UPDATED 事件接管任务。
     */
    public void scheduleIfOwned(ScheduleTask task) {
        if (task == null || !started.get()) {
            // 启动早期 scheduler 尚未 start 时忽略，靠 reload() 兜底
            return;
        }
        if (!JmqttContext.currentNodeName().equals(task.getOwnerBrokerId())) {
            return;
        }
        if (timeouts.containsKey(task.getTimerId())) {
            return;
        }
        long now = System.currentTimeMillis() / 1000L;
        schedule(task, Math.max((task.getExpireAt() - now) * 1000L, 100L));
    }

    public boolean exists(String timerId) {
        // 查持久化存储而非本地 Timeout 映射：跨节点调用也能正确判断任务是否存在
        return storage.get(timerId) != null;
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
        // 只提取标量供 lambda 捕获：task.data 可能是完整消息 JSON，若整个 task 被 Timeout
        // 闭包持有，会在整个延迟期内多留一份大对象。到点后统一从 storage 读最新快照。
        final String timerId = task.getTimerId();
        final String type = task.getType();
        final int cycle = task.getCycle() != null ? task.getCycle() : 0;
        final long fallbackExpire = task.getExpire() != null ? task.getExpire() : 0L;

        // 幂等：先取消同 timerId 的旧 Timeout，避免 create 本地 schedule 与 CQ UPDATED 事件
        // 重复注册导致旧 Timeout 泄漏、到点重复 dispatch。
        Timeout old = timeouts.remove(timerId);
        if (old != null) {
            old.cancel();
        }
        TimerTask timerTask = timeout -> {
            timeouts.remove(timerId);
            if (timeout.isCancelled()) {
                return;
            }
            // 二次确认：任务仍存在且 owner 仍是本节点才执行。
            // 防网络分区时旧 owner 假死、任务已被新 owner 抢占后，旧 owner 到点仍重复执行。
            ScheduleTask fresh = storage.get(timerId);
            if (fresh == null || !JmqttContext.currentNodeName().equals(fresh.getOwnerBrokerId())) {
                log.debug("Skip dispatch, task gone or owner changed: timerId={}", timerId);
                // handler 不会执行，释放 DELAY_PUB 配额，避免泄漏
                if (TimerType.DELAY_PUB.name().equals(type)) {
                    TimerUtil.releaseDelayPubQuotaOnce(timerId);
                }
                return;
            }
            dispatchTask(fresh);
            if (cycle == 1) {
                // 用 fresh 的周期值重新调度：fresh 是最新快照，避免闭包里的旧值覆盖 reschedule 结果
                long period = fresh.getExpire() != null ? fresh.getExpire() : fallbackExpire;
                long nextExpireAt = System.currentTimeMillis() / 1000L + period;
                fresh.setExpireAt(nextExpireAt);
                storage.save(fresh);
                schedule(fresh, period * 1000L);
            } else {
                storage.remove(timerId);
            }
        };

        Timeout timeout = wheelTimer.newTimeout(timerTask,
                Math.max(delayMs, 100L), TimeUnit.MILLISECONDS);
        timeouts.put(timerId, timeout);
        // 软上限告警：超过阈值只提示一次，回落后重置，不打日志风暴，也不拒绝调度以免丢任务
        if (timeouts.size() > TIMEOUT_WARN_THRESHOLD) {
            if (timeoutOverflowWarned.compareAndSet(false, true)) {
                log.warn("ScheduleTaskScheduler local timeouts exceeded threshold: size={}, threshold={}, possible task backlog",
                        timeouts.size(), TIMEOUT_WARN_THRESHOLD);
            }
        } else {
            timeoutOverflowWarned.set(false);
        }
        log.debug("Schedule task added: timerId={}, type={}, delayMs={}, cycle={}",
                timerId, type, delayMs, cycle);
    }

    private void dispatchTask(ScheduleTask task) {
        // 同一 timerId 同时只 dispatch 一次，防 failover 假死窗口内旧 owner 与新 owner 重复执行
        if (!dispatching.add(task.getTimerId())) {
            log.warn("Duplicate dispatch skipped: timerId={}, type={}", task.getTimerId(), task.getType());
            return;
        }
        try {
            TaskHandler handler = handlers.get(task.getType());
            if (handler == null) {
                log.warn("No handler registered for schedule task type: {}, timerId={}",
                        task.getType(), task.getTimerId());
                return;
            }
            handler.handle(task);
        } catch (Exception e) {
            log.error("Schedule task execution error: timerId={}, type={}",
                    task.getTimerId(), task.getType(), e);
        } finally {
            dispatching.remove(task.getTimerId());
        }
    }

    public int activeTaskCount() {
        // 查持久化存储的任务总数，而非本地 Timeout 数量（后者只反映本节点已调度的任务）
        return storage.loadAll().size();
    }
}
