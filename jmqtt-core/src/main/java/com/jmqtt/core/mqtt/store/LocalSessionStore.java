package com.jmqtt.core.mqtt.store;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.map.MapUtil;
import cn.hutool.core.util.IdUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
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
    private final long maxOfflineMsgNum;

    public LocalSessionStore(SubscriptionMatcher subscriptionMatcher, long maxOfflineMsgNum) {
        this.subscriptionMatcher = subscriptionMatcher;
        this.maxOfflineMsgNum = maxOfflineMsgNum;
        startFlushThread();
        startOfflineFlushThread();
    }

    private void startFlushThread() {
        if (!flushRunning.compareAndSet(false, true)) {
            return;
        }
        flushThread = Thread.startVirtualThread(this::flushLoop);
        log.debug("Session DB batch flush thread started, batchSize={}, queueCapacity={}",
                DB_FLUSH_BATCH_SIZE, DB_FLUSH_QUEUE_CAPACITY);
        startSubFlushThread();
    }

    private void startSubFlushThread() {
        if (!subFlushRunning.compareAndSet(false, true)) {
            return;
        }
        subFlushThread = Thread.startVirtualThread(this::subFlushLoop);
        log.debug("Subscription DB batch flush thread started, batchSize={}, queueCapacity={}",
                SUB_FLUSH_BATCH_SIZE, SUB_FLUSH_QUEUE_CAPACITY);
    }

    private void startOfflineFlushThread() {
        if (!offlineFlushRunning.compareAndSet(false, true)) {
            return;
        }
        offlineFlushThread = Thread.startVirtualThread(this::offlineFlushLoop);
        log.debug("Offline DB batch flush thread started, batchSize={}, queueCapacity={}",
                OFFLINE_FLUSH_BATCH_SIZE, OFFLINE_FLUSH_QUEUE_CAPACITY);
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

    private static final int DB_FLUSH_BATCH_SIZE = 100;
    private static final int DB_FLUSH_QUEUE_CAPACITY = 65536;
    private static final long DB_BATCH_WINDOW_MS = 50;

    private static final int SUB_FLUSH_BATCH_SIZE = 100;
    private static final int SUB_FLUSH_QUEUE_CAPACITY = 65536;
    private static final long SUB_BATCH_WINDOW_MS = 50;

    private static final int OFFLINE_FLUSH_BATCH_SIZE = 100;
    private static final int OFFLINE_FLUSH_QUEUE_CAPACITY = 65536;
    private static final long OFFLINE_BATCH_WINDOW_MS = 50;

    private final BlockingQueue<SessionState> dbFlushQueue = new LinkedBlockingQueue<>(DB_FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean flushRunning = new AtomicBoolean(false);
    private Thread flushThread;

    private final BlockingQueue<SubFlushTask> subFlushQueue = new LinkedBlockingQueue<>(SUB_FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean subFlushRunning = new AtomicBoolean(false);
    private Thread subFlushThread;

    private final BlockingQueue<OfflineFlushTask> offlineFlushQueue = new LinkedBlockingQueue<>(OFFLINE_FLUSH_QUEUE_CAPACITY);
    private final AtomicBoolean offlineFlushRunning = new AtomicBoolean(false);
    private Thread offlineFlushThread;

    enum SubFlushTaskType {UPSERT, DELETE}

    record SubFlushTask(SubFlushTaskType type, Subscription subscription) {
    }

    enum OfflineFlushTaskType {UPSERT, CLEAR_CLIENT}

    record OfflineFlushTask(OfflineFlushTaskType type, String clientId, String content, String subscriptionOption,
                            Long gmtCreate) {
        static OfflineFlushTask upsert(String clientId, String content, String subscriptionOption, Long gmtCreate) {
            return new OfflineFlushTask(OfflineFlushTaskType.UPSERT, clientId, content, subscriptionOption, gmtCreate);
        }

        static OfflineFlushTask clear(String clientId) {
            return new OfflineFlushTask(OfflineFlushTaskType.CLEAR_CLIENT, clientId, null, null, null);
        }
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
            } else {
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
        sessionCache.put(clientId, sessionState);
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
        Session session = buildPO(sessionState);
        return DB.getInstance().operate(sqlSession -> sqlSession.getMapper(SessionMapper.class).insertOrUpdate(session));
    }

    @Override
    public boolean storeSessionLocalOnlyAsync(SessionState sessionState) {
        String clientId = sessionState.getClientId();
        if (!flushRunning.get()) {
            return storeSessionLocalOnly(sessionState);
        }
        if (!dbFlushQueue.offer(sessionState)) {
            log.warn("DB flush queue full ({}), fallback to sync write, clientId={}", DB_FLUSH_QUEUE_CAPACITY, clientId);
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
        log.debug("DB batch flush thread started.");
        try {
            while (flushRunning.get()) {
                SessionState first = dbFlushQueue.take();
                List<SessionState> batch = new ArrayList<>(DB_FLUSH_BATCH_SIZE);
                batch.add(first);
                dbFlushQueue.drainTo(batch, DB_FLUSH_BATCH_SIZE - 1);
                SessionState next = dbFlushQueue.poll(DB_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    dbFlushQueue.drainTo(batch, DB_FLUSH_BATCH_SIZE - batch.size());
                }
                flushBatch(batch);
            }
        } catch (InterruptedException e) {
            if (flushRunning.get()) {
                log.warn("DB batch flush thread interrupted unexpectedly, restarting...");
                startFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("DB batch flush loop crashed, restarting...", t);
            if (flushRunning.get()) {
                startFlushThread();
            }
        }
        List<SessionState> remaining = new ArrayList<>();
        dbFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("DB batch flush thread exited, draining remaining {} items...", remaining.size());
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
                log.warn("DB batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Throwable t) {
            log.error("DB batch flush failed for {} items", batch.size(), t);
            for (SessionState state : batch) {
                try {
                    storeSessionLocalOnly(state);
                } catch (Throwable e) {
                    log.error("Single-item DB flush fallback failed, clientId={}", state.getClientId(), e);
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
        dbFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Draining {} remaining session states to DB before shutdown.", remaining.size());
            flushBatch(remaining);
        }
        drainSubscriptions();
        drainOffline();
        log.info("DB flush queues drained, shutdown complete.");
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
            log.info("Draining {} remaining subscription tasks to DB before shutdown.", remaining.size());
            subFlushBatch(remaining);
        }
    }

    private void drainOffline() {
        if (!offlineFlushRunning.compareAndSet(true, false)) {
            return;
        }
        if (offlineFlushThread != null) {
            offlineFlushThread.interrupt();
        }
        try {
            Thread.sleep(100);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        List<OfflineFlushTask> remaining = new ArrayList<>();
        offlineFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Draining {} remaining offline tasks to DB before shutdown.", remaining.size());
            offlineFlushBatch(remaining);
        }
    }

    @Override
    public boolean storeSubscription(Subscription subscription) {
        return DB.getInstance().operate(sqlSession -> {
            SubscriptionMapper mapper = sqlSession.getMapper(SubscriptionMapper.class);
            SubscriptionDO subscriptionDO = buildSubscriptionDO(subscription);
            SubscriptionDO exist = mapper.selectOne(Wrappers.lambdaQuery(SubscriptionDO.class)
                    .eq(SubscriptionDO::getClientId, subscriptionDO.getClientId())
                    .eq(SubscriptionDO::getTopic, subscriptionDO.getTopic()));
            if (exist != null) {
                subscriptionDO.setId(exist.getId());
                mapper.updateById(subscriptionDO);
            } else {
                mapper.insert(subscriptionDO);
            }
            return null;
        });
    }

    @Override
    public boolean storeSubscriptionLocalOnlyAsync(Subscription subscription) {
        if (!subFlushRunning.get()) {
            return storeSubscription(subscription);
        }
        if (!subFlushQueue.offer(new SubFlushTask(SubFlushTaskType.UPSERT, subscription))) {
            log.warn("Subscription DB flush queue full ({}), fallback to sync write, clientId={}, topic={}",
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
            log.warn("Subscription DB flush queue full ({}), fallback to sync delete, clientId={}, topic={}",
                    SUB_FLUSH_QUEUE_CAPACITY, clientId, topic);
            return delSubscription(clientId, topic);
        }
        return true;
    }

    private SubscriptionDO buildSubscriptionDO(Subscription subscription) {
        SubscriptionDO subscriptionDO = SubscriptionDO.builder()
                .id(IdUtil.getSnowflakeNextId())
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
        Map<String, String> property = subscription.getProperty();
        if (property != null && !property.isEmpty()) {
            subscriptionDO.setProperty(JSONUtil.toJsonStr(property));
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
    public boolean storeOfflineMsg(String clientId, Message message, SubscriptionOption option) {
        String optionJson = option != null ? JSONUtil.toJsonStr(option) : null;
        return DB.getInstance().operate(sqlSession -> {
            OfflineMessage offlineMessage = OfflineMessage.builder()
                    .id(IdUtil.getSnowflakeNextId())
                    .clientId(clientId)
                    .content(JSONUtil.toJsonStr(message))
                    .subscriptionOption(optionJson)
                    .gmtCreate(message.getStoreTime())
                    .build();
            boolean inserted = sqlSession.getMapper(OfflineMessageMapper.class).insertOrUpdate(offlineMessage);
            long count = sqlSession.getMapper(OfflineMessageMapper.class).selectCount(Wrappers.lambdaQuery(OfflineMessage.class).eq(OfflineMessage::getClientId, clientId));
            if (count > maxOfflineMsgNum) {
                long trimCount = count - maxOfflineMsgNum;
                sqlSession.getMapper(OfflineMessageMapper.class).delete(Wrappers.lambdaUpdate(OfflineMessage.class).eq(OfflineMessage::getClientId, clientId).orderByAsc(OfflineMessage::getGmtCreate).last("limit " + trimCount));
            }
            return inserted;
        });
    }

    @Override
    public boolean storeOfflineMsgLocalOnlyAsync(String clientId, Message message, SubscriptionOption option) {
        String content = JSONUtil.toJsonStr(message);
        String optionJson = option != null ? JSONUtil.toJsonStr(option) : null;
        if (!offlineFlushRunning.get()) {
            return storeOfflineMsg(clientId, message, option);
        }
        if (!offlineFlushQueue.offer(OfflineFlushTask.upsert(clientId, content, optionJson, message.getStoreTime()))) {
            log.warn("Offline flush queue full ({}), fallback to sync storeOfflineMsg, clientId={}",
                    OFFLINE_FLUSH_QUEUE_CAPACITY, clientId);
            return storeOfflineMsg(clientId, message, option);
        }
        return true;
    }

    @Override
    public Collection<OfflineMessage> getOfflineBatch(String clientId, int offset, int limit) {
        List<OfflineMessage> page = DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(OfflineMessageMapper.class).selectList(Wrappers.lambdaQuery(OfflineMessage.class).eq(OfflineMessage::getClientId, clientId)
                        .orderByAsc(OfflineMessage::getGmtCreate).last("limit " + limit + " offset " + offset))
        );
        if (page == null || page.isEmpty()) {
            return Collections.emptyList();
        }
        return page;
    }

    @Override
    public boolean clearOfflineMsg(String clientId) {
        return DB.getInstance().operate(sqlSession ->
                sqlSession.getMapper(OfflineMessageMapper.class).delete(
                        Wrappers.lambdaUpdate(OfflineMessage.class).eq(OfflineMessage::getClientId, clientId)
                )
        ) > 0;
    }

    @Override
    public boolean clearOfflineMsgLocalOnlyAsync(String clientId) {
        if (!offlineFlushRunning.get()) {
            return clearOfflineMsg(clientId);
        }
        if (!offlineFlushQueue.offer(OfflineFlushTask.clear(clientId))) {
            log.warn("Offline flush queue full ({}), fallback to sync clearOfflineMsg, clientId={}",
                    OFFLINE_FLUSH_QUEUE_CAPACITY, clientId);
            return clearOfflineMsg(clientId);
        }
        return true;
    }

    private void subFlushLoop() {
        log.debug("Subscription DB batch flush thread started.");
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
                log.warn("Subscription DB batch flush thread interrupted unexpectedly, restarting...");
                startSubFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("Subscription DB batch flush loop crashed, restarting...", t);
            if (subFlushRunning.get()) {
                startSubFlushThread();
            }
        }
        List<SubFlushTask> remaining = new ArrayList<>();
        subFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Subscription DB batch flush thread exited, draining remaining {} items...", remaining.size());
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
                        SubscriptionDO subscriptionDO = buildSubscriptionDO(task.subscription());
                        SubscriptionDO exist = mapper.selectOne(Wrappers.lambdaQuery(SubscriptionDO.class)
                                .eq(SubscriptionDO::getClientId, subscriptionDO.getClientId())
                                .eq(SubscriptionDO::getTopic, subscriptionDO.getTopic()));
                        if (exist != null) {
                            subscriptionDO.setId(exist.getId());
                            mapper.updateById(subscriptionDO);
                        } else {
                            mapper.insert(subscriptionDO);
                        }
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
                log.warn("Subscription DB batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Throwable t) {
            log.error("Subscription DB batch flush failed for {} items", batch.size(), t);
            for (SubFlushTask task : batch) {
                try {
                    if (task.type() == SubFlushTaskType.UPSERT) {
                        storeSubscription(task.subscription());
                    } else {
                        delSubscription(task.subscription().getClientId(), task.subscription().getTopic());
                    }
                } catch (Throwable e) {
                    log.error("Single-item Subscription DB flush fallback failed, clientId={}, topic={}",
                            task.subscription().getClientId(), task.subscription().getTopic(), e);
                }
            }
        }
    }

    private void offlineFlushLoop() {
        log.debug("Offline DB batch flush thread started.");
        try {
            while (offlineFlushRunning.get()) {
                OfflineFlushTask first = offlineFlushQueue.take();
                List<OfflineFlushTask> batch = new ArrayList<>(OFFLINE_FLUSH_BATCH_SIZE);
                batch.add(first);
                offlineFlushQueue.drainTo(batch, OFFLINE_FLUSH_BATCH_SIZE - 1);
                OfflineFlushTask next = offlineFlushQueue.poll(OFFLINE_BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    batch.add(next);
                    offlineFlushQueue.drainTo(batch, OFFLINE_FLUSH_BATCH_SIZE - batch.size());
                }
                offlineFlushBatch(batch);
            }
        } catch (InterruptedException e) {
            if (offlineFlushRunning.get()) {
                log.warn("Offline DB batch flush thread interrupted unexpectedly, restarting...");
                startOfflineFlushThread();
                return;
            }
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("Offline DB batch flush loop crashed, restarting...", t);
            if (offlineFlushRunning.get()) {
                startOfflineFlushThread();
            }
        }
        List<OfflineFlushTask> remaining = new ArrayList<>();
        offlineFlushQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            log.info("Offline DB batch flush thread exited, draining remaining {} items...", remaining.size());
            offlineFlushBatch(remaining);
        }
    }

    private void offlineFlushBatch(List<OfflineFlushTask> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        try {
            Set<String> upsertClientIds = new LinkedHashSet<>();
            DB.getInstance().batchOperate(sqlSession -> {
                OfflineMessageMapper mapper = sqlSession.getMapper(OfflineMessageMapper.class);
                for (OfflineFlushTask task : batch) {
                    switch (task.type()) {
                        case UPSERT -> {
                            mapper.insertOrUpdate(OfflineMessage.builder()
                                    .id(IdUtil.getSnowflakeNextId())
                                    .clientId(task.clientId())
                                    .content(task.content())
                                    .subscriptionOption(task.subscriptionOption())
                                    .gmtCreate(task.gmtCreate())
                                    .build());
                            upsertClientIds.add(task.clientId());
                        }
                        case CLEAR_CLIENT -> mapper.delete(
                                Wrappers.lambdaUpdate(OfflineMessage.class).eq(OfflineMessage::getClientId, task.clientId())
                        );
                    }
                }
                return null;
            });
            if (!upsertClientIds.isEmpty()) {
                DB.getInstance().operate(sqlSession -> {
                    OfflineMessageMapper mapper = sqlSession.getMapper(OfflineMessageMapper.class);
                    for (String clientId : upsertClientIds) {
                        long count = mapper.selectCount(Wrappers.lambdaQuery(OfflineMessage.class).eq(OfflineMessage::getClientId, clientId));
                        if (count > maxOfflineMsgNum) {
                            mapper.delete(Wrappers.lambdaUpdate(OfflineMessage.class)
                                    .eq(OfflineMessage::getClientId, clientId).orderByAsc(OfflineMessage::getGmtCreate).last("limit " + (count - maxOfflineMsgNum)));
                        }
                    }
                    return null;
                });
            }
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            if (elapsed > 100) {
                log.warn("Offline DB batch flush slow: {}ms for {} items", elapsed, batch.size());
            }
        } catch (Throwable t) {
            log.error("Offline DB batch flush failed for {} items", batch.size(), t);
            for (OfflineFlushTask task : batch) {
                try {
                    switch (task.type()) {
                        case UPSERT -> {
                            SubscriptionOption taskOpt = StrUtil.isNotBlank(task.subscriptionOption())
                                    ? JSONUtil.toBean(task.subscriptionOption(), SubscriptionOption.class) : null;
                            storeOfflineMsg(task.clientId(),
                                    JSONUtil.toBean(task.content(), Message.class), taskOpt);
                        }
                        case CLEAR_CLIENT -> clearOfflineMsg(task.clientId());
                    }
                } catch (Throwable e) {
                    log.error("Single-item Offline DB flush fallback failed, clientId={}, type={}",
                            task.clientId(), task.type(), e);
                }
            }
        }
    }

}
