package com.jmqtt.core.mqtt.store;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.map.MapUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.core.toolkit.IdWorker;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.model.Message;
import com.jmqtt.core.mqtt.model.Subscription;
import com.jmqtt.core.mqtt.model.SubscriptionOption;
import com.jmqtt.core.mqtt.store.persist.DB;
import com.jmqtt.core.mqtt.store.persist.mapper.OfflineMessageMapper;
import com.jmqtt.core.mqtt.store.persist.mapper.SessionMapper;
import com.jmqtt.core.mqtt.store.persist.mapper.SubscriptionMapper;
import com.jmqtt.core.mqtt.store.persist.po.OfflineMessage;
import com.jmqtt.core.mqtt.store.persist.po.Session;
import com.jmqtt.core.mqtt.store.persist.po.SubscriptionDO;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

@Slf4j
@Getter
public class LocalSessionStore implements SessionStore {

    private final SubscriptionMatcher subscriptionMatcher;

    public LocalSessionStore(SubscriptionMatcher subscriptionMatcher) {
        this.subscriptionMatcher = subscriptionMatcher;
        startFlushThread();
    }

    private void startFlushThread() {
        if (!flushRunning.compareAndSet(false, true)) {
            return;
        }
        flushThread = Thread.startVirtualThread(this::flushLoop);
        log.info("Session H2 batch flush thread started, batchSize={}, queueCapacity={}",
                H2_FLUSH_BATCH_SIZE, H2_FLUSH_QUEUE_CAPACITY);
        startSubFlushThread();
    }

    private void startSubFlushThread() {
        if (!subFlushRunning.compareAndSet(false, true)) {
            return;
        }
        subFlushThread = Thread.startVirtualThread(this::subFlushLoop);
        log.info("Subscription H2 batch flush thread started, batchSize={}, queueCapacity={}",
                SUB_FLUSH_BATCH_SIZE, SUB_FLUSH_QUEUE_CAPACITY);
    }

    /**
     * session
     */
    private final Map<String, SessionState> sessionCache = new ConcurrentHashMap<>(512);

    /**
     * Qos 1、2产生的过程消息
     */
    private final Map<String, ConcurrentHashMap<Integer, Message>> inboundCache = new ConcurrentHashMap<>(128);
    private final Map<String, ConcurrentHashMap<Integer, Message>> outboundCache = new ConcurrentHashMap<>(128);
    private final Map<String, ConcurrentHashMap<Integer, Object>> outboundSecCache = new ConcurrentHashMap<>(128);

    private static final int H2_FLUSH_BATCH_SIZE = 100;
    private static final int H2_FLUSH_QUEUE_CAPACITY = 8192;
    private static final long H2_BATCH_WINDOW_MS = 10;

    private static final int SUB_FLUSH_BATCH_SIZE = 200;
    private static final int SUB_FLUSH_QUEUE_CAPACITY = 65536;
    private static final long SUB_BATCH_WINDOW_MS = 10;

    private final BlockingQueue<SessionState> h2FlushQueue = new LinkedBlockingQueue<>(H2_FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean flushRunning = new AtomicBoolean(false);
    private Thread flushThread;

    private final BlockingQueue<SubFlushTask> subFlushQueue = new LinkedBlockingQueue<>(SUB_FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean subFlushRunning = new AtomicBoolean(false);
    private Thread subFlushThread;

    enum SubFlushTaskType {UPSERT, DELETE}

    record SubFlushTask(SubFlushTaskType type, Subscription subscription) {
    }

    @Override
    public SessionState getSession(String clientId) {
        if (StrUtil.isBlank(clientId)) {
            return null;
        }
        SessionState s = sessionCache.get(clientId);
        if (s == null) {
            if (JmqttCluster.isClusterEnabled()) {
                s = JmqttCluster.getSession(clientId);
                if (s != null) {
                    sessionCache.put(clientId, s);
                    log.debug("getSession hit cluster IMap, clientId={}, brokerId={}", clientId, s.getBrokerId());
                }
            }
            if (s == null) {
                Session session = DB.getInstance().operate(sqlSession -> sqlSession.getMapper(SessionMapper.class).selectById(clientId));
                if (session != null) {
                    s = new SessionState(session);
                    sessionCache.put(clientId, s);
                }
            }
        }
        if (s == null) {
            s = new SessionState(clientId, SessionState.StateEnum.NEVER_CONNECTED);
        }
        return s;
    }



    @Override
    public List<Session> getSessionList(Collection<String> clientIds) {
        return DB.getInstance().operate(sqlSession -> sqlSession.getMapper(SessionMapper.class).selectByIds(clientIds));
    }

    @Override
    public boolean storeSession(SessionState sessionState) {
        String clientId = sessionState.getClientId();
        boolean result = storeSessionLocalOnlyAsync(sessionState);
        if (result && !SessionState.StateEnum.NEVER_CONNECTED.equals(sessionState.getState())) {
            JmqttCluster.putSession(clientId, sessionState);
        }
        return result;
    }

    @Override
    public void clearLocalSessionCache(String clientId) {
        sessionCache.remove(clientId);
    }

    @Override
    public boolean storeSessionLocalOnly(SessionState sessionState) {
        String clientId = sessionState.getClientId();
        Session session = buildPO(sessionState);
        sessionCache.put(clientId, sessionState);
        return DB.getInstance().operate(sqlSession -> sqlSession.getMapper(SessionMapper.class).insertOrUpdate(session));
    }

    @Override
    public boolean storeSessionLocalOnlyAsync(SessionState sessionState) {
        String clientId = sessionState.getClientId();
        sessionCache.put(clientId, sessionState);
        if (!flushRunning.get()) {
            return storeSessionLocalOnly(sessionState);
        }
        if (!h2FlushQueue.offer(sessionState)) {
            log.warn("H2 flush queue full ({}), fallback to sync write, clientId={}", H2_FLUSH_QUEUE_CAPACITY, clientId);
            return storeSessionLocalOnly(sessionState);
        }
        return true;
    }

    private Session buildPO(SessionState sessionState) {
        String clientId = sessionState.getClientId();
        Session session = Session.builder().clientId(clientId)
                .brokerId(sessionState.getBrokerId())
                .state(sessionState.getState().getCode())
                .onlineTime(sessionState.getOnlineTime())
                .offlineTime(sessionState.getOfflineTime())
                .version(sessionState.getVersion())
                .address(sessionState.getAddress())
                .cleanStart(sessionState.getCleanStart())
                .keepalive(sessionState.getKeepalive())
                .build();
        Map<Integer, Object> propertyMap = sessionState.getPropertyMap();
        if (propertyMap != null) {
            session.setProperty(JSONUtil.toJsonStr(propertyMap));
        }
        return session;
    }

    private void flushLoop() {
        log.info("H2 batch flush thread started.");
        try {
            while (flushRunning.get()) {
                SessionState first = h2FlushQueue.take();
                List<SessionState> batch = new ArrayList<>(H2_FLUSH_BATCH_SIZE);
                batch.add(first);
                h2FlushQueue.drainTo(batch, H2_FLUSH_BATCH_SIZE - 1);
                SessionState next = h2FlushQueue.poll(H2_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    h2FlushQueue.drainTo(batch, H2_FLUSH_BATCH_SIZE - batch.size());
                }
                flushBatch(batch);
            }
        } catch (InterruptedException e) {
            if (flushRunning.get()) {
                log.warn("H2 batch flush thread interrupted unexpectedly, restarting...");
                startFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("H2 batch flush loop crashed, restarting...", t);
            if (flushRunning.get()) {
                startFlushThread();
            }
        }
        List<SessionState> remaining = new ArrayList<>();
        h2FlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("H2 batch flush thread exited, draining remaining {} items...", remaining.size());
            flushBatch(remaining);
        }
    }

    private void flushBatch(List<SessionState> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        try {
            DB.getInstance().batchOperate(sqlSession -> {
                SessionMapper mapper = sqlSession.getMapper(SessionMapper.class);
                for (SessionState state : batch) {
                    mapper.insertOrUpdate(buildPO(state));
                }
                return null;
            });
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            if (elapsed > 100) {
                log.warn("H2 batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Throwable t) {
            log.error("H2 batch flush failed for {} items", batch.size(), t);
            for (SessionState state : batch) {
                try {
                    storeSessionLocalOnly(state);
                } catch (Throwable e) {
                    log.error("Single-item H2 flush fallback failed, clientId={}", state.getClientId(), e);
                }
            }
        }
    }

    public void drainAndFlushAll() {
        if (!flushRunning.compareAndSet(true, false)) {
            return;
        }
        if (flushThread != null) {
            flushThread.interrupt();
        }
        try {
            Thread.sleep(100);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        List<SessionState> remaining = new ArrayList<>();
        h2FlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Draining {} remaining session states to H2 before shutdown.", remaining.size());
            flushBatch(remaining);
        }
        drainSubscriptions();
        log.info("H2 flush queues drained, shutdown complete.");
    }

    private void drainSubscriptions() {
        if (!subFlushRunning.compareAndSet(true, false)) {
            return;
        }
        if (subFlushThread != null) {
            subFlushThread.interrupt();
        }
        try {
            Thread.sleep(100);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        List<SubFlushTask> remaining = new ArrayList<>();
        subFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Draining {} remaining subscription tasks to H2 before shutdown.", remaining.size());
            subFlushBatch(remaining);
        }
    }

    @Override
    public boolean storeSubscription(Subscription subscription) {
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(SubscriptionMapper.class).upsert(buildSubscriptionDO(subscription))
        );
    }

    @Override
    public boolean storeSubscriptionLocalOnlyAsync(Subscription subscription) {
        if (!subFlushRunning.get()) {
            return storeSubscription(subscription);
        }
        if (!subFlushQueue.offer(new SubFlushTask(SubFlushTaskType.UPSERT, subscription))) {
            log.warn("Subscription H2 flush queue full ({}), fallback to sync write, clientId={}, topic={}",
                    SUB_FLUSH_QUEUE_CAPACITY, subscription.getClientId(), subscription.getTopic());
            return storeSubscription(subscription);
        }
        return true;
    }

    @Override
    public boolean delSubscriptionLocalOnlyAsync(String clientId, String topic) {
        if (!subFlushRunning.get()) {
            return delSubscription(clientId, topic);
        }
        Subscription fake = new Subscription(null, clientId, topic, 0, null);
        if (!subFlushQueue.offer(new SubFlushTask(SubFlushTaskType.DELETE, fake))) {
            log.warn("Subscription H2 flush queue full ({}), fallback to sync delete, clientId={}, topic={}",
                    SUB_FLUSH_QUEUE_CAPACITY, clientId, topic);
            return delSubscription(clientId, topic);
        }
        return true;
    }

    private SubscriptionDO buildSubscriptionDO(Subscription subscription) {
        SubscriptionDO subscriptionDO = SubscriptionDO.builder()
                .id(IdWorker.getId())
                .brokerId(subscription.getBrokerId())
                .clientId(subscription.getClientId())
                .topic(subscription.getTopic())
                .qos(subscription.getQos())
                .subRes(subscription.getSubRes())
                .build();
        SubscriptionOption option = subscription.getOption();
        if (option != null) {
            subscriptionDO.setOpt(JSONUtil.toJsonStr(option));
        }
        return subscriptionDO;
    }

    @Override
    public boolean delSubscription(String clientId, String topic) {
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(SubscriptionMapper.class)
                        .delete(
                                Wrappers.lambdaUpdate(SubscriptionDO.class)
                                        .eq(SubscriptionDO::getClientId, clientId)
                                        .eq(SubscriptionDO::getTopic, topic)
                        )
        ) > 0;
    }

    @Override
    public boolean clearSubscription(String clientId) {
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(SubscriptionMapper.class).delete(
                        Wrappers.lambdaUpdate(SubscriptionDO.class)
                                .eq(SubscriptionDO::getClientId, clientId)
                )
        ) > 0;
    }

    @Override
    public Set<Subscription> getSubscriptions(String clientId) {
        Set<Subscription> clusterResult = JmqttCluster.getSubscriptionsOfClient(clientId);
        if (clusterResult != null && !clusterResult.isEmpty()) {
            return clusterResult;
        }
        List<SubscriptionDO> subscriptionDOList = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(SubscriptionMapper.class).selectList(Wrappers.lambdaQuery(SubscriptionDO.class).eq(SubscriptionDO::getClientId, clientId))
        );
        return subscriptionDOList.stream().map(Subscription::of).collect(Collectors.toSet());
    }

    @Override
    public Subscription getOneSubscription(String clientId, String topic) {
        Subscription clusterResult = JmqttCluster.getOneSubscriptionOfClient(clientId, topic);
        if (clusterResult != null) {
            return clusterResult;
        }
        SubscriptionDO subscriptionDO = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(SubscriptionMapper.class).selectOne(Wrappers.lambdaQuery(SubscriptionDO.class)
                        .eq(SubscriptionDO::getClientId, clientId).eq(SubscriptionDO::getTopic, topic))
        );
        return subscriptionDO != null ? Subscription.of(subscriptionDO) : null;
    }

    @Override
    public Set<Subscription> getAllSubscription() {
        List<SubscriptionDO> subscriptionDOList = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(SubscriptionMapper.class).selectList(Wrappers.lambdaQuery(SubscriptionDO.class))
        );
        return subscriptionDOList.stream().map(Subscription::of).collect(Collectors.toSet());
    }

    @Override
    public boolean cacheInboundMsg(String clientId, Message message) {
        ConcurrentHashMap<Integer, Message> v = inboundCache.get(clientId);
        if (v == null) {
            synchronized (inboundCache) {
                v = inboundCache.computeIfAbsent(clientId, k -> MapUtil.newConcurrentHashMap(128));
            }
        }
        v.put(message.getMsgId(), message);
        return true;
    }

    @Override
    public boolean existInboundMsg(String clientId, Integer msgId) {
        ConcurrentHashMap<Integer, Message> v = inboundCache.get(clientId);
        if (v != null) {
            return v.containsKey(msgId);
        }
        return false;
    }

    @Override
    public Message releaseInboundMsg(String clientId, Integer msgId) {
        ConcurrentHashMap<Integer, Message> v = inboundCache.get(clientId);
        if (msgId == null) {
            if (v != null) {
                v.clear();
                inboundCache.remove(clientId);
            }
            return null;
        } else {
            if (v == null) {
                log.debug("inflow message cache does not exist. client: {}", clientId);
                return null;
            }
            return v.remove(msgId);
        }
    }

    @Override
    public Collection<Message> getAllInboundMsg(String clientId) {
        ConcurrentHashMap<Integer, Message> v = inboundCache.get(clientId);
        if (v == null || v.isEmpty()) {
            return List.of();
        }
        return v.values();
    }

    @Override
    public boolean cacheOutboundMsg(String clientId, Message message) {
        ConcurrentHashMap<Integer, Message> v = outboundCache.get(clientId);
        if (v == null) {
            synchronized (outboundCache) {
                v = outboundCache.computeIfAbsent(clientId, k -> MapUtil.newConcurrentHashMap(128));
            }
        }
        v.put(message.getMsgId(), message);
        return true;
    }

    @Override
    public Collection<Message> getAllOutboundMsg(String clientId) {
        ConcurrentHashMap<Integer, Message> v = outboundCache.get(clientId);
        if (v == null || v.isEmpty()) {
            return List.of();
        }
        return v.values();
    }

    @Override
    public Message releaseOutboundMsg(String clientId, Integer msgId) {
        ConcurrentHashMap<Integer, Message> v = outboundCache.get(clientId);
        if (msgId == null) {
            if (v != null) {
                v.clear();
                outboundCache.remove(clientId);
            }
            return null;
        } else {
            if (v == null) {
                log.debug("outflow message cache does not exist. client: {}", clientId);
                return null;
            } else {
                Message removed = v.remove(msgId);
                if (removed == null) {
                    log.debug("outflow message: [{}] not found for client: {}", msgId, clientId);
                }
                return removed;
            }
        }
    }

    @Override
    public boolean cacheOutboundSecMsgId(String clientId, int msgId) {
        ConcurrentHashMap<Integer, Object> v = outboundSecCache.get(clientId);
        if (v == null) {
            synchronized (outboundSecCache) {
                v = outboundSecCache.computeIfAbsent(clientId, k -> MapUtil.newConcurrentHashMap(128));
            }
        }
        v.put(msgId, 1);
        return true;
    }

    @Override
    public boolean releaseOutboundSecMsgId(String clientId, Integer msgId) {
        ConcurrentHashMap<Integer, Object> v = outboundSecCache.get(clientId);
        if (msgId == null) {
            if (v != null) {
                v.clear();
                outboundSecCache.remove(clientId);
            }
            return true;
        } else {
            if (v == null) {
                log.debug("outflow sec cache does not exist. client: {}", clientId);
                return false;
            }
            Object os = v.remove(msgId);
            return os != null;
        }
    }

    @Override
    public List<Integer> getAllOutboundSecMsgId(String clientId) {
        ConcurrentHashMap<Integer, Object> v = outboundSecCache.get(clientId);
        if (v == null) {
            return List.of();
        }
        return CollUtil.newArrayList(v.keys());
    }

    @Override
    public boolean storeOfflineMsg(String clientId, Message message) {
        return DB.getInstance().operate(sqlSession -> {
            OfflineMessage offlineMessage = OfflineMessage.builder()
                    .id(IdWorker.getId())
                    .clientId(clientId)
                    .content(JSONUtil.toJsonStr(message))
                    .gmtCreate(message.getStoreTime())
                    .build();
            return sqlSession.getMapper(OfflineMessageMapper.class).insertOrUpdate(offlineMessage);
        });
    }

    @Override
    public Collection<Message> getAllOfflineMsg(String clientId) {
        List<OfflineMessage> offlineMessageList = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(OfflineMessageMapper.class).selectList(Wrappers.lambdaQuery(OfflineMessage.class).eq(OfflineMessage::getClientId, clientId))
        );
        return offlineMessageList.stream().map(off -> JSONUtil.toBean(off.getContent(), Message.class)).collect(Collectors.toList());
    }

    @Override
    public boolean clearOfflineMsg(String clientId) {
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(OfflineMessageMapper.class).delete(Wrappers.lambdaUpdate(OfflineMessage.class).eq(OfflineMessage::getClientId, clientId))
        ) > 0;
    }

    private void subFlushLoop() {
        log.info("Subscription H2 batch flush thread started.");
        try {
            while (subFlushRunning.get()) {
                SubFlushTask first = subFlushQueue.take();
                List<SubFlushTask> batch = new ArrayList<>(SUB_FLUSH_BATCH_SIZE);
                batch.add(first);
                subFlushQueue.drainTo(batch, SUB_FLUSH_BATCH_SIZE - 1);
                SubFlushTask next = subFlushQueue.poll(SUB_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    subFlushQueue.drainTo(batch, SUB_FLUSH_BATCH_SIZE - batch.size());
                }
                subFlushBatch(batch);
            }
        } catch (InterruptedException e) {
            if (subFlushRunning.get()) {
                log.warn("Subscription H2 batch flush thread interrupted unexpectedly, restarting...");
                startSubFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("Subscription H2 batch flush loop crashed, restarting...", t);
            if (subFlushRunning.get()) {
                startSubFlushThread();
            }
        }
        List<SubFlushTask> remaining = new ArrayList<>();
        subFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Subscription H2 batch flush thread exited, draining remaining {} items...", remaining.size());
            subFlushBatch(remaining);
        }
    }

    private void subFlushBatch(List<SubFlushTask> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        try {
            DB.getInstance().batchOperate(sqlSession -> {
                SubscriptionMapper mapper = sqlSession.getMapper(SubscriptionMapper.class);
                for (SubFlushTask task : batch) {
                    if (task.type() == SubFlushTaskType.UPSERT) {
                        mapper.upsert(buildSubscriptionDO(task.subscription()));
                    } else {
                        mapper.delete(Wrappers.lambdaUpdate(SubscriptionDO.class)
                                .eq(SubscriptionDO::getClientId, task.subscription().getClientId())
                                .eq(SubscriptionDO::getTopic, task.subscription().getTopic()));
                    }
                }
                return null;
            });
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            if (elapsed > 100) {
                log.warn("Subscription H2 batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Throwable t) {
            log.error("Subscription H2 batch flush failed for {} items", batch.size(), t);
            for (SubFlushTask task : batch) {
                try {
                    if (task.type() == SubFlushTaskType.UPSERT) {
                        storeSubscription(task.subscription());
                    } else {
                        delSubscription(task.subscription().getClientId(), task.subscription().getTopic());
                    }
                } catch (Throwable e) {
                    log.error("Single-item subscription H2 flush fallback failed, clientId={}, topic={}",
                            task.subscription().getClientId(), task.subscription().getTopic(), e);
                }
            }
        }
    }

}
