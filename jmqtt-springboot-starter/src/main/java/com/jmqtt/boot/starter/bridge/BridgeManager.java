package com.jmqtt.boot.starter.bridge;

import com.jmqtt.boot.starter.bridge.driver.KafkaBridgeDriver;
import com.jmqtt.boot.starter.bridge.driver.MysqlBridgeDriver;
import com.jmqtt.boot.starter.bridge.driver.PostgresBridgeDriver;
import com.jmqtt.boot.starter.bridge.driver.RabbitmqBridgeDriver;
import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeMetrics;
import com.jmqtt.boot.starter.bridge.model.BridgePublishRecord;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.boot.starter.bridge.store.BridgeStore;
import com.jmqtt.core.JmqttBroker;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.bridge.BridgePublishRequest;
import com.jmqtt.core.mqtt.bridge.BrokerEventListener;
import com.jmqtt.core.mqtt.bridge.PublishEvent;
import com.jmqtt.core.mqtt.helper.TopicFilterUtil;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.lang.IgniteBiPredicate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 桥接器总控：所有驱动由 starter 统一管理，core 仅通过 BrokerEventListener / BrokerPublishApi 交互。
 *
 * <p>执行模型：owner 单点执行，owner 由服务内部按集群存活节点哈希决策（页面不暴露节点选择），
 * 节点离开时由 2s 周期巡检自动抢占接管，避免多节点重复 Sink 转发或重复 Source 消费。
 *
 * <p>Sink 事件跨节点投递：core 的 {@code firePublish} 仅在本节点分发，非 owner 节点通过
 * Ignite messaging 按 consistentId 把事件定向单播给该桥接器的 owner，由 owner 驱动统一投递，
 * 保证客户端无论连接到哪个 broker 节点都能被 Sink 捕获且只转发一次。
 */
@Slf4j
@Component
public class BridgeManager implements BrokerEventListener, IgniteBiPredicate<UUID, Object> {

    /** 跨节点定向转发 Sink 发布事件的 Ignite messaging topic */
    public static final String PUBLISH_TOPIC = "jmqtt-bridge-publish";
    private static final int MAX_FORWARD_HOPS = 2;

    /** 方向能力矩阵：kafka/rabbitmq/rocketmq/mqtt/websocket 双向；mysql/postgresql/redis 仅 Sink */
    public static final Map<String, Set<String>> TYPE_DIRECTIONS = Map.of(
            "kafka", Set.of(BridgeRule.DIRECTION_SINK, BridgeRule.DIRECTION_SOURCE),
            "rabbitmq", Set.of(BridgeRule.DIRECTION_SINK, BridgeRule.DIRECTION_SOURCE),
            "rocketmq", Set.of(BridgeRule.DIRECTION_SINK, BridgeRule.DIRECTION_SOURCE),
            "mqtt", Set.of(BridgeRule.DIRECTION_SINK, BridgeRule.DIRECTION_SOURCE),
            "websocket", Set.of(BridgeRule.DIRECTION_SINK, BridgeRule.DIRECTION_SOURCE),
            "mysql", Set.of(BridgeRule.DIRECTION_SINK),
            "postgresql", Set.of(BridgeRule.DIRECTION_SINK),
            "redis", Set.of(BridgeRule.DIRECTION_SINK)
    );

    private static final Map<String, String> CONFIG_LABELS = new LinkedHashMap<>();

    static {
        CONFIG_LABELS.put("bootstrapServers", "Bootstrap Servers");
        CONFIG_LABELS.put("acks", "Acks");
        CONFIG_LABELS.put("retries", "Retries");
        CONFIG_LABELS.put("lingerMs", "Linger (ms)");
        CONFIG_LABELS.put("groupId", "Consumer Group");
        CONFIG_LABELS.put("autoOffsetReset", "Auto Offset Reset");
        CONFIG_LABELS.put("securityProtocol", "Security Protocol");
        CONFIG_LABELS.put("saslMechanism", "SASL Mechanism");
        CONFIG_LABELS.put("username", "Username");
        CONFIG_LABELS.put("password", "Password");
        CONFIG_LABELS.put("host", "Host");
        CONFIG_LABELS.put("port", "Port");
        CONFIG_LABELS.put("database", "Database");
        CONFIG_LABELS.put("sslmode", "SSL Mode");
        CONFIG_LABELS.put("useSSL", "Use SSL");
        CONFIG_LABELS.put("serverTimezone", "Server Timezone");
        CONFIG_LABELS.put("virtualHost", "Virtual Host");
        CONFIG_LABELS.put("exchange", "Exchange");
        CONFIG_LABELS.put("exchangeType", "Exchange Type");
        CONFIG_LABELS.put("sourceQueue", "Source Queue (可选)");
        CONFIG_LABELS.put("maxPoolSize", "连接池大小");
        CONFIG_LABELS.put("maxRetries", "最大重试次数");
        CONFIG_LABELS.put("retryBackoffMs", "重试退避 (ms)");
        CONFIG_LABELS.put("queueCapacity", "队列容量");
        CONFIG_LABELS.put("circuitBreakThreshold", "熔断失败阈值");
        CONFIG_LABELS.put("circuitBreakMs", "熔断时长 (ms)");
    }

    private static final Set<String> SECRET_KEYS = Set.of("password", "secretKey", "accessKey", "token");

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> Thread.ofVirtual().name("jmqtt-bridge-sync").unstarted(r));

    private final Map<String, RuntimeHolder> runtimes = new ConcurrentHashMap<>();
    private final Map<String, BridgeMetrics> metrics = new ConcurrentHashMap<>();
    /** 全节点可见的 SINK 路由表：bridgeId -> SinkRoute，仅含已启用且存在有效 SINK 规则的桥接器 */
    private volatile Map<String, SinkRoute> sinkRoutes = Map.of();

    @Getter
    private volatile boolean started = false;

    public BridgeManager(JmqttBroker broker) {
        // 依赖注入确保 broker.startup() 已完成，Ignite 集群与扩展点已就绪
    }

    @PostConstruct
    public void init() {
        BridgeStore.init();
        if (JmqttContext.getEventRegistry() != null) {
            JmqttContext.getEventRegistry().register(this);
        }
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite != null) {
            try {
                ignite.message().localListen(PUBLISH_TOPIC, this);
            } catch (Exception e) {
                log.error("[Bridge] register publish listener failed", e);
            }
        }
        started = true;
        electOwners();
        syncRuntimes();
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                electOwners();
                syncRuntimes();
            } catch (Exception e) {
                log.warn("[Bridge] periodic sync failed", e);
            }
        }, 2, 2, TimeUnit.SECONDS);
        log.info("[Bridge] manager started, localBrokerId={}", JmqttCluster.getLocalBrokerId());
    }

    @PreDestroy
    public void close() {
        started = false;
        scheduler.shutdownNow();
        if (JmqttContext.getEventRegistry() != null) {
            JmqttContext.getEventRegistry().unregister(this);
        }
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite != null) {
            try {
                ignite.message().stopLocalListen(PUBLISH_TOPIC, this);
            } catch (Exception e) {
                log.warn("[Bridge] unregister publish listener failed", e);
            }
        }
        for (String id : List.copyOf(runtimes.keySet())) {
            stopRuntime(id);
        }
        BridgeStore.close();
    }

    @Override
    public void onPublish(PublishEvent event) {
        if (!started || event == null || event.getOriginBridgeId() != null) {
            return;
        }
        Map<String, SinkRoute> routes = sinkRoutes;
        if (routes.isEmpty() || event.getTopic() == null) {
            return;
        }
        String self = JmqttCluster.getLocalBrokerId();
        List<BridgePublishRecord> pending = null;
        for (Map.Entry<String, SinkRoute> e : routes.entrySet()) {
            String bridgeId = e.getKey();
            SinkRoute route = e.getValue();
            String owner = route.ownerBrokerId;
            if (owner == null || owner.isBlank() || !route.matches(event.getTopic())) {
                continue;
            }
            if (self != null && self.equals(owner)) {
                RuntimeHolder holder = runtimes.get(bridgeId);
                if (holder != null && holder.driver != null && holder.hasSink) {
                    try {
                        holder.driver.onPublish(event);
                    } catch (Exception ex) {
                        log.warn("[Bridge] onPublish failed, bridgeId={}", bridgeId, ex);
                    }
                }
            } else {
                if (pending == null) pending = new ArrayList<>();
                pending.add(new BridgePublishRecord(bridgeId, event, 0));
            }
        }
        if (pending != null) {
            for (BridgePublishRecord rec : pending) {
                sendToOwner(rec);
            }
        }
    }

    /** 接收其他节点定向转发来的 Sink 事件；仅投递本节点 driver，不再二次广播 */
    @Override
    public boolean apply(UUID nodeId, Object msg) {
        if (!started || !(msg instanceof BridgePublishRecord rec)) {
            return true;
        }
        String self = JmqttCluster.getLocalBrokerId();
        String owner = resolveOwner(rec.getBridgeId());
        if (owner == null || owner.isBlank()) {
            return true;
        }
        if (self != null && self.equals(owner)) {
            RuntimeHolder holder = runtimes.get(rec.getBridgeId());
            if (holder != null && holder.driver != null && holder.hasSink) {
                try {
                    holder.driver.onPublish(rec.toPublishEvent());
                } catch (Exception e) {
                    log.warn("[Bridge] forwarded onPublish failed, bridgeId={}", rec.getBridgeId(), e);
                }
            }
        } else if (rec.getHops() < MAX_FORWARD_HOPS) {
            // owner 切换瞬间消息落到了旧 owner，再按最新 owner 转一次
            rec.setHops(rec.getHops() + 1);
            sendToOwner(rec);
        }
        return true;
    }

    private String resolveOwner(String bridgeId) {
        SinkRoute route = sinkRoutes.get(bridgeId);
        if (route != null && route.ownerBrokerId != null) {
            return route.ownerBrokerId;
        }
        BridgeDefinition def = BridgeStore.getDefinition(bridgeId);
        return def == null ? null : def.getOwnerBrokerId();
    }

    /** 按 consistentId 定向单播给 owner（node id 在重启后会变，不能用 forNodeId） */
    private void sendToOwner(BridgePublishRecord rec) {
        String owner = resolveOwner(rec.getBridgeId());
        if (owner == null || owner.isBlank()) {
            return;
        }
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return;
        }
        try {
            // 按 consistentId 匹配而非 node id（重启后 node id 会变），并避免 ClusterGroup.forPredicate 的 lambda
            ClusterNode target = null;
            for (ClusterNode node : ignite.cluster().nodes()) {
                if (Objects.equals(owner, node.consistentId())) {
                    target = node;
                    break;
                }
            }
            if (target == null) {
                log.debug("[Bridge] owner node not in topology, bridgeId={}, owner={}",
                        rec.getBridgeId(), owner);
                return;
            }
            ignite.message(ignite.cluster().forNode(target)).send(PUBLISH_TOPIC, rec);
        } catch (Exception e) {
            log.warn("[Bridge] forward publish to owner failed, bridgeId={}, owner={}",
                    rec.getBridgeId(), owner, e);
        }
    }

    /** owner 内部决策：按 alive 节点列表对 bridgeId 哈希取模，确定性分散且不暴露给用户 */
    public void electOwners() {
        Set<String> alive = JmqttCluster.aliveBrokerIds();
        if (alive.isEmpty()) {
            return;
        }
        List<String> sorted = new ArrayList<>(alive);
        sorted.sort(Comparator.naturalOrder());
        String self = JmqttCluster.getLocalBrokerId();
        for (BridgeDefinition def : BridgeStore.allDefinitions()) {
            int slot = Math.floorMod(def.getId() == null ? 0 : def.getId().hashCode(), sorted.size());
            String expectedOwner = sorted.get(slot);
            if (!self.equals(expectedOwner) || expectedOwner.equals(def.getOwnerBrokerId())) {
                continue;
            }
            boolean won = BridgeStore.claimOwner(def.getId(), self, def.getOwnerBrokerId());
            if (won) {
                log.info("[Bridge] claimed owner, bridgeId={}, owner={}", def.getId(), self);
            }
        }
    }

    /** 依据缓存中的定义与规则，启停/重建本节点负责的驱动 */
    public void syncRuntimes() {
        String self = JmqttCluster.getLocalBrokerId();
        Map<String, BridgeDefinition> definitions = new LinkedHashMap<>();
        List<BridgeDefinition> all = BridgeStore.allDefinitions();
        for (BridgeDefinition d : all) {
            definitions.put(d.getId(), d);
        }
        for (Map.Entry<String, RuntimeHolder> e : runtimes.entrySet()) {
            if (!definitions.containsKey(e.getKey())) {
                stopRuntime(e.getKey());
            }
        }
        Map<String, SinkRoute> routes = new HashMap<>();
        for (BridgeDefinition def : all) {
            BridgeMetrics m = metrics.computeIfAbsent(def.getId(), k -> new BridgeMetrics());
            RuntimeHolder existing = runtimes.get(def.getId());
            List<BridgeRule> rules = BridgeStore.rulesOf(def.getId());
            boolean hasUsableRules = hasUsableRules(def.getType(), rules);
            if (def.isEnabled() && isDriverAvailable(def.getType())
                    && def.getOwnerBrokerId() != null && !def.getOwnerBrokerId().isBlank()) {
                List<BridgeRule> sinkRules = new ArrayList<>();
                for (BridgeRule r : rules) {
                    if (r.isEnabled() && BridgeRule.DIRECTION_SINK.equals(r.getDirection())
                            && isDirectionSupported(def.getType(), BridgeRule.DIRECTION_SINK)) {
                        sinkRules.add(r);
                    }
                }
                if (!sinkRules.isEmpty()) {
                    routes.put(def.getId(), new SinkRoute(def.getOwnerBrokerId(), sinkRules));
                }
            }
            boolean shouldRun = def.isEnabled()
                    && self != null && self.equals(def.getOwnerBrokerId())
                    && isDriverAvailable(def.getType())
                    && hasUsableRules;
            long fingerprint = fingerprint(def, rules);
            if (!shouldRun) {
                if (existing != null) {
                    stopRuntime(def.getId());
                }
                if (!def.isEnabled()) {
                    m.setStatus("DISABLED");
                } else if (!isDriverAvailable(def.getType())) {
                    m.setStatus("UNSUPPORTED");
                } else if (!hasUsableRules) {
                    m.setStatus("NO_RULES");
                } else if (def.getOwnerBrokerId() == null || !JmqttCluster.aliveBrokerIds().contains(def.getOwnerBrokerId())) {
                    m.setStatus("NO_OWNER");
                } else {
                    m.setStatus("STANDBY");
                }
                continue;
            }
            if (existing != null && existing.fingerprint == fingerprint) {
                continue;
            }
            if (existing != null) {
                stopRuntime(def.getId());
            }
            try {
                BridgeDriver driver = createDriver(def.getType());
                RuntimeHolder holder = new RuntimeHolder(def, fingerprint, driver, m, rules);
                runtimes.put(def.getId(), holder);
                driver.start(def, rules, holder.context());
                m.setStatus("RUNNING");
                m.setLastConnectedAt(System.currentTimeMillis());
            } catch (Exception ex) {
                log.error("[Bridge] start failed, bridgeId={}, type={}", def.getId(), def.getType(), ex);
                m.setStatus("ERROR");
                m.setLastError(ex.getMessage());
            }
        }
        // 清理已删除桥接器的指标
        metrics.keySet().retainAll(definitions.keySet());
        sinkRoutes = routes;
    }

    private void stopRuntime(String id) {
        RuntimeHolder holder = runtimes.remove(id);
        if (holder != null && holder.driver != null) {
            try {
                holder.driver.stop();
            } catch (Exception e) {
                log.warn("[Bridge] stop failed, bridgeId={}", id, e);
            }
        }
    }

    private static long fingerprint(BridgeDefinition def, List<BridgeRule> rules) {
        long h = def.getUpdatedAt() * 31 + (def.getConfig() == null ? 0 : def.getConfig().hashCode());
        for (BridgeRule r : rules) {
            // 纳入规则全部关键字段，避免仅依赖 updatedAt 时漏判驱动重建
            h = h * 31 + r.getUpdatedAt() + r.getCreatedAt();
            h = h * 31 + r.getQos() * 7 + (r.isEnabled() ? 1 : 0) + (r.isRetain() ? 2 : 0);
            h = h * 31 + strHash(r.getDirection()) + strHash(r.getTopicFilter()) + strHash(r.getTargetTopic());
            h = h * 31 + strHash(r.getTargetTopicExpr()) + strHash(r.getDefaultTargetTopic()) + strHash(r.getSqlTemplate());
        }
        return h;
    }

    private static int strHash(String s) {
        return s == null ? 0 : s.hashCode();
    }

    /** 是否存在启用且方向被该类型支持的规则 */
    public static boolean hasUsableRules(String type, List<BridgeRule> rules) {
        if (rules == null || rules.isEmpty()) return false;
        for (BridgeRule r : rules) {
            if (r.isEnabled() && isDirectionSupported(type, r.getDirection())) {
                return true;
            }
        }
        return false;
    }

    public static boolean isDriverAvailable(String type) {
        return "kafka".equalsIgnoreCase(type) || "rabbitmq".equalsIgnoreCase(type)
                || "postgresql".equalsIgnoreCase(type) || "mysql".equalsIgnoreCase(type);
    }

    public static boolean isDirectionSupported(String type, String direction) {
        if (direction == null) return false;
        Set<String> allowed = TYPE_DIRECTIONS.get(type == null ? "" : type.toLowerCase());
        return allowed != null && allowed.contains(direction);
    }

    public static BridgeDriver createDriver(String type) {
        if ("kafka".equalsIgnoreCase(type)) return new KafkaBridgeDriver();
        if ("postgresql".equalsIgnoreCase(type)) return new PostgresBridgeDriver();
        if ("mysql".equalsIgnoreCase(type)) return new MysqlBridgeDriver();
        if ("rabbitmq".equalsIgnoreCase(type)) return new RabbitmqBridgeDriver();
        throw new IllegalArgumentException("桥接器驱动尚未实现: " + type);
    }

    /** 连通性测试：优先复用运行中驱动，否则创建临时驱动执行 test 后立即关闭 */
    public void test(BridgeDefinition def, List<BridgeRule> rules) {
        if (!isDriverAvailable(def.getType())) {
            throw new IllegalArgumentException("桥接器驱动尚未实现: " + def.getType());
        }
        RuntimeHolder holder = runtimes.get(def.getId());
        if (holder != null && holder.driver != null && holder.fingerprint == fingerprint(def, rules)) {
            holder.driver.test(def, rules);
            return;
        }
        BridgeDriver temp = createDriver(def.getType());
        try {
            temp.test(def, rules);
        } finally {
            try {
                temp.stop();
            } catch (Exception ignored) {
            }
        }
    }

    public BridgeMetrics metricsOf(String bridgeId) {
        return metrics.computeIfAbsent(bridgeId, k -> new BridgeMetrics());
    }

    public String runtimeStatus(String bridgeId) {
        RuntimeHolder h = runtimes.get(bridgeId);
        return h == null || h.driver == null ? "STOPPED" : h.driver.status();
    }

    public static Map<String, Object> capabilities() {
        Map<String, Object> result = new LinkedHashMap<>();
        TYPE_DIRECTIONS.forEach((type, dirs) -> {
            Map<String, Object> info = new LinkedHashMap<>();
            info.put("label", type.toUpperCase());
            info.put("directions", List.copyOf(dirs));
            info.put("implemented", isDriverAvailable(type));
            info.put("configFields", configFields(type));
            result.put(type, info);
        });
        return result;
    }

    private static List<Map<String, String>> configFields(String type) {
        List<String> keys = switch (type) {
            case "kafka" -> List.of("bootstrapServers", "acks", "retries", "lingerMs", "groupId",
                    "autoOffsetReset", "securityProtocol", "saslMechanism", "username", "password");
            case "postgresql" -> List.of("host", "port", "database", "username", "password",
                    "sslmode", "maxPoolSize");
            case "rabbitmq" -> List.of("host", "port", "virtualHost", "username", "password",
                    "exchange", "exchangeType", "sourceQueue", "useSSL");
            case "rocketmq" -> List.of("nameServer", "group", "accessKey", "secretKey");
            case "mqtt" -> List.of("host", "port", "username", "password", "clientId", "ssl");
            case "mysql" -> List.of("host", "port", "database", "username", "password",
                    "useSSL", "serverTimezone", "maxPoolSize");
            case "redis" -> List.of("host", "port", "password", "database");
            case "websocket" -> List.of("url", "reconnect", "reconnectInterval");
            default -> List.of();
        };
        List<Map<String, String>> list = new ArrayList<>();
        for (String key : keys) {
            Map<String, String> f = new LinkedHashMap<>();
            f.put("key", key);
            f.put("label", CONFIG_LABELS.getOrDefault(key, key));
            f.put("secret", SECRET_KEYS.contains(key) ? "true" : "false");
            if ("autoOffsetReset".equals(key)) {
                f.put("options", "latest,earliest,none");
            } else if ("useSSL".equals(key)) {
                f.put("options", "false,true");
            } else if ("exchangeType".equals(key)) {
                f.put("options", "topic,direct,fanout");
            }
            list.add(f);
        }
        return list;
    }

    /** 本节点缓存的 SINK 路由快照，仅用于热路径预过滤，不参与 Ignite 序列化 */
    private static final class SinkRoute {
        final String ownerBrokerId;
        final List<BridgeRule> rules;

        SinkRoute(String ownerBrokerId, List<BridgeRule> rules) {
            this.ownerBrokerId = ownerBrokerId;
            this.rules = List.copyOf(rules);
        }

        boolean matches(String topic) {
            for (BridgeRule r : rules) {
                if (r.getTopicFilter() != null && TopicFilterUtil.isMatch(topic, r.getTopicFilter())) {
                    return true;
                }
            }
            return false;
        }
    }

    private final class RuntimeHolder {
        final BridgeDefinition definition;
        final long fingerprint;
        final BridgeDriver driver;
        final BridgeMetrics metrics;
        final boolean hasSink;

        RuntimeHolder(BridgeDefinition definition, long fingerprint, BridgeDriver driver, BridgeMetrics metrics,
                      List<BridgeRule> rules) {
            this.definition = definition;
            this.fingerprint = fingerprint;
            this.driver = driver;
            this.metrics = metrics;
            this.hasSink = rules != null && rules.stream().anyMatch(r ->
                    r.isEnabled() && BridgeRule.DIRECTION_SINK.equals(r.getDirection())
                            && isDirectionSupported(definition.getType(), BridgeRule.DIRECTION_SINK));
        }

        BridgeContext context() {
            return new BridgeContext() {
                @Override
                public boolean publishToBroker(BridgeDefinition def, BridgeRule rule, String topic,
                                               int qos, boolean retain, byte[] payload) {
                    BridgePublishRequest req = new BridgePublishRequest();
                    req.setTopic(topic);
                    req.setQos(qos);
                    req.setRetain(retain);
                    req.setPayload(payload);
                    req.setClientId("bridge:" + def.getId());
                    req.setOriginBridgeId(def.getId());
                    return JmqttContext.getPublishApi() != null
                            && JmqttContext.getPublishApi().publishFromBridge(req);
                }

                @Override public void onSuccess() { metrics.getSuccess().incrementAndGet(); }
                @Override public void onFailure(String error) {
                    metrics.getFailed().incrementAndGet();
                    metrics.setLastError(error);
                }
                @Override public void onRetry() { metrics.getRetried().incrementAndGet(); }
                @Override public void onDrop() { metrics.getDropped().incrementAndGet(); }
                @Override public void onStatus(String status, String lastError) {
                    metrics.setStatus(status);
                    metrics.setLastError(lastError);
                    if ("RUNNING".equals(status)) {
                        metrics.setLastConnectedAt(System.currentTimeMillis());
                    }
                }
            };
        }
    }
}
