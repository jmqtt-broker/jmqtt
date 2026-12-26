package com.jmqtt.core.cluster;

import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.model.SessionState;
import com.jmqtt.core.mqtt.model.Subscription;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheMetrics;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cluster.BaselineNode;
import org.apache.ignite.cluster.ClusterMetrics;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;

import javax.cache.Cache;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 集群只读巡检门面，面向控制台「集群管理」页面。
 *
 * <p>所有 Ignite 访问均 try-catch 就地降级，集群关闭或节点离开期间不向管理端抛异常。
 * 扫描 sessionCache / subscriptionCache 时使用无 filter 的 ScanQuery，在 Java 侧按 brokerId 归集，
 * 避免自定义 Ignite lambda filter 触发 SerializedLambda 反序列化失败，且单次请求只扫描一次全量。
 */
@Slf4j
public final class ClusterInspectionService {

    private ClusterInspectionService() {
    }

    @Data
    public static class Summary {
        private String clusterState = "UNKNOWN";
        private int nodeCount;
        private int keeperCount;
        private int workerCount;
        private int baselineNodeCount;
        private long onlineConnections;
        private long totalSubscriptions;
        private int cacheCount;
        private String localBrokerId;
    }

    @Data
    public static class NodeInfo {
        private String brokerId;
        private String nodeUuid;
        private String role;
        private List<String> addresses = new ArrayList<>();
        private List<String> hostNames = new ArrayList<>();
        private String version;
        /** Ignite 节点 CPU 负载，0~1 */
        private double cpuLoad;
        private long heapUsed;
        private long heapMax;
        /** JVM 堆内存使用百分比，0~100 */
        private double heapUsagePercent;
        private long upTimeMs;
        private long startTime;
        private int threadCount;
        private int totalCpus;
        private int activeJobs;
        private long onlineConnections;
        private long subscriptionCount;
        private boolean inBaseline;
        private boolean local;
    }

    @Data
    public static class NodeDetail extends NodeInfo {
        /** 仅本节点返回启动期集群配置快照，其余节点为 null */
        private Map<String, Object> localConfig;
    }

    @Data
    public static class CacheInfo {
        private String name;
        private String cacheMode;
        private String atomicityMode;
        private int backups;
        private String dataRegionName;
        /** 本地节点持有的条目数（含备份分区） */
        private long size;
        private long heapEntriesCount;
        private long offHeapEntriesCount;
        private long cacheGets;
        private long cachePuts;
        private long cacheRemovals;
        private long cacheHits;
        private long cacheMisses;
        /** 命中率百分比，statistics 未启用时为 null */
        private Double hitPercent;
        private double averageGetTime;
    }

    public static Summary summary() {
        Summary s = new Summary();
        s.setLocalBrokerId(JmqttCluster.getLocalBrokerId());
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return s;
        }
        try {
            s.setClusterState(String.valueOf(ignite.cluster().state()));
        } catch (Exception e) {
            log.warn("[ClusterInspection] read cluster state failed", e);
        }
        try {
            Collection<String> names = ignite.cacheNames();
            s.setCacheCount(names == null ? 0 : names.size());
        } catch (Exception e) {
            log.debug("[ClusterInspection] read cache names count failed", e);
        }
        List<NodeInfo> nodeList = nodes();
        s.setNodeCount(nodeList.size());
        for (NodeInfo n : nodeList) {
            if ("keeper".equals(n.getRole())) s.setKeeperCount(s.getKeeperCount() + 1);
            else if ("worker".equals(n.getRole())) s.setWorkerCount(s.getWorkerCount() + 1);
            if (n.isInBaseline()) s.setBaselineNodeCount(s.getBaselineNodeCount() + 1);
            s.setOnlineConnections(s.getOnlineConnections() + n.getOnlineConnections());
            s.setTotalSubscriptions(s.getTotalSubscriptions() + n.getSubscriptionCount());
        }
        return s;
    }

    public static List<NodeInfo> nodes() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return Collections.emptyList();
        }
        Collection<ClusterNode> clusterNodes;
        Set<String> baselineIds;
        try {
            clusterNodes = ignite.cluster().nodes();
            Collection<BaselineNode> baseline = ignite.cluster().currentBaselineTopology();
            baselineIds = baseline == null ? Collections.emptySet()
                    : baseline.stream().map(b -> String.valueOf(b.consistentId())).collect(Collectors.toSet());
        } catch (Exception e) {
            log.warn("[ClusterInspection] read topology failed", e);
            return Collections.emptyList();
        }
        Aggregate agg = aggregate();
        String localBrokerId = JmqttCluster.getLocalBrokerId();
        List<NodeInfo> result = new ArrayList<>(clusterNodes.size());
        for (ClusterNode node : clusterNodes) {
            String brokerId = String.valueOf(node.consistentId());
            NodeInfo vo = new NodeInfo();
            vo.setBrokerId(brokerId);
            vo.setNodeUuid(node.id() == null ? null : node.id().toString());
            Object roleAttr = attr(node, "jmqtt.role");
            vo.setRole(roleAttr == null ? "unknown" : String.valueOf(roleAttr));
            vo.setAddresses(node.addresses() == null ? new ArrayList<>() : new ArrayList<>(node.addresses()));
            vo.setHostNames(node.hostNames() == null ? new ArrayList<>() : new ArrayList<>(node.hostNames()));
            vo.setVersion(node.version() == null ? null : node.version().toString());
            vo.setInBaseline(baselineIds.contains(brokerId));
            vo.setLocal(brokerId.equals(localBrokerId));
            vo.setOnlineConnections(agg.connections.getOrDefault(brokerId, 0L));
            vo.setSubscriptionCount(agg.subscriptions.getOrDefault(brokerId, 0L));

            try {
                ClusterMetrics m = node.metrics();
                if (m != null) {
                    vo.setCpuLoad(m.getCurrentCpuLoad());
                    vo.setHeapUsed(m.getHeapMemoryUsed());
                    vo.setHeapMax(m.getHeapMemoryMaximum());
                    vo.setHeapUsagePercent(m.getHeapMemoryMaximum() > 0
                            ? m.getHeapMemoryUsed() * 100.0 / m.getHeapMemoryMaximum() : 0);
                    vo.setUpTimeMs(m.getUpTime());
                    vo.setStartTime(m.getStartTime());
                    vo.setThreadCount(m.getCurrentThreadCount());
                    vo.setTotalCpus(m.getTotalCpus());
                    vo.setActiveJobs(m.getCurrentActiveJobs());
                }
            } catch (Exception e) {
                log.debug("[ClusterInspection] read metrics failed, brokerId={}", brokerId, e);
            }
            result.add(vo);
        }
        // 本节点优先，其次按 brokerId 升序，保证轮询期间列表顺序稳定
        result.sort(Comparator.comparing((NodeInfo n) -> !n.isLocal())
                .thenComparing(NodeInfo::getBrokerId, Comparator.nullsLast(Comparator.naturalOrder())));
        return result;
    }

    public static NodeDetail nodeDetail(String brokerId) {
        if (brokerId == null || brokerId.isBlank()) {
            return null;
        }
        for (NodeInfo n : nodes()) {
            if (brokerId.equals(n.getBrokerId())) {
                NodeDetail detail = new NodeDetail();
                detail.setBrokerId(n.getBrokerId());
                detail.setNodeUuid(n.getNodeUuid());
                detail.setRole(n.getRole());
                detail.setAddresses(n.getAddresses());
                detail.setHostNames(n.getHostNames());
                detail.setVersion(n.getVersion());
                detail.setCpuLoad(n.getCpuLoad());
                detail.setHeapUsed(n.getHeapUsed());
                detail.setHeapMax(n.getHeapMax());
                detail.setHeapUsagePercent(n.getHeapUsagePercent());
                detail.setUpTimeMs(n.getUpTimeMs());
                detail.setStartTime(n.getStartTime());
                detail.setThreadCount(n.getThreadCount());
                detail.setTotalCpus(n.getTotalCpus());
                detail.setActiveJobs(n.getActiveJobs());
                detail.setOnlineConnections(n.getOnlineConnections());
                detail.setSubscriptionCount(n.getSubscriptionCount());
                detail.setInBaseline(n.isInBaseline());
                detail.setLocal(n.isLocal());
                if (n.isLocal()) {
                    detail.setLocalConfig(localClusterConfig());
                }
                return detail;
            }
        }
        return null;
    }

    public static List<CacheInfo> caches() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return Collections.emptyList();
        }
        Collection<String> names;
        try {
            names = ignite.cacheNames();
        } catch (Exception e) {
            log.warn("[ClusterInspection] read cache names failed", e);
            return Collections.emptyList();
        }
        List<CacheInfo> result = new ArrayList<>();
        for (String name : names) {
            CacheInfo vo = new CacheInfo();
            vo.setName(name);
            try {
                IgniteCache<?, ?> cache = ignite.cache(name);
                if (cache == null) continue;
                CacheConfiguration<?, ?> cfg = cache.getConfiguration(CacheConfiguration.class);
                if (cfg != null) {
                    vo.setCacheMode(cfg.getCacheMode() == null ? null : cfg.getCacheMode().name());
                    vo.setAtomicityMode(cfg.getAtomicityMode() == null ? null : cfg.getAtomicityMode().name());
                    vo.setBackups(cfg.getBackups());
                    vo.setDataRegionName(cfg.getDataRegionName());
                }
                CacheMetrics m = cache.metrics();
                if (m != null) {
                    vo.setSize(m.getSize());
                    vo.setHeapEntriesCount(m.getHeapEntriesCount());
                    vo.setOffHeapEntriesCount(m.getOffHeapEntriesCount());
                    vo.setCacheGets(m.getCacheGets());
                    vo.setCachePuts(m.getCachePuts());
                    vo.setCacheRemovals(m.getCacheRemovals());
                    vo.setCacheHits(m.getCacheHits());
                    vo.setCacheMisses(m.getCacheMisses());
                    vo.setAverageGetTime(m.getAverageGetTime());
                    long total = m.getCacheHits() + m.getCacheMisses();
                    if (total > 0) {
                        vo.setHitPercent(m.getCacheHits() * 100.0 / total);
                    }
                }
            } catch (Exception e) {
                log.debug("[ClusterInspection] read cache info failed, name={}", name, e);
            }
            result.add(vo);
        }
        result.sort(Comparator.comparing(CacheInfo::getName, Comparator.nullsLast(Comparator.naturalOrder())));
        return result;
    }

    /** 仅本节点可读的启动期集群配置快照，与 BrokerConfigVO.ClusterInfo 口径一致 */
    private static Map<String, Object> localClusterConfig() {
        Map<String, Object> map = new LinkedHashMap<>();
        try {
            ClusterConfig c = JmqttContext.getJmqttConfig() == null
                    ? null : JmqttContext.getJmqttConfig().getCluster();
            if (c == null) return map;
            map.put("currentNodeName", c.getCurrentNodeName());
            map.put("role", c.getRole() == null ? null : c.getRole().name());
            map.put("localAddress", c.getLocalAddress());
            map.put("port", c.getPort());
            map.put("communicationPort", c.getCommunicationPort());
            map.put("localPortRange", c.getLocalPortRange());
            map.put("communicationPortRange", c.getCommunicationPortRange());
            map.put("advertisedAddress", c.getAdvertisedAddress());
            map.put("advertisedPort", c.getAdvertisedPort());
            map.put("advertisedCommunicationPort", c.getAdvertisedCommunicationPort());
            map.put("seedNodes", c.getSeedNodes());
            map.put("nodeStoragePath", c.getNodeStoragePath());
            map.put("igniteLogEnabled", c.getIgniteLogEnabled());
            map.put("cleanStorageOnStart", c.getCleanStorageOnStart());
        } catch (Exception e) {
            log.debug("[ClusterInspection] read local cluster config failed", e);
        }
        return map;
    }

    private static Object attr(ClusterNode node, String key) {
        try {
            return node.attribute(key);
        } catch (Exception e) {
            return null;
        }
    }

    private static Aggregate aggregate() {
        Aggregate agg = new Aggregate();
        IgniteCache<String, SessionState> sessionCache = null;
        IgniteCache<String, Subscription> subscriptionCache = null;
        try {
            sessionCache = JmqttCluster.getSessionCache();
        } catch (Exception e) {
            log.debug("[ClusterInspection] get sessionCache failed", e);
        }
        try {
            subscriptionCache = JmqttCluster.getSubscriptionCache();
        } catch (Exception e) {
            log.debug("[ClusterInspection] get subscriptionCache failed", e);
        }
        if (sessionCache != null) {
            Set<String> aliveBrokerIds = JmqttCluster.aliveBrokerIds();
            try (QueryCursor<Cache.Entry<String, SessionState>> cur =
                         sessionCache.query(new ScanQuery<String, SessionState>())) {
                for (Cache.Entry<String, SessionState> e : cur) {
                    SessionState s = e.getValue();
                    if (s == null || s.getState() != SessionState.StateEnum.ONLINE) continue;
                    String brokerId = s.getBrokerId();
                    // 仅统计所属节点仍在拓扑中的连接，排除节点离开/重启后的残留 ONLINE
                    if (brokerId == null || !aliveBrokerIds.contains(brokerId)) continue;
                    agg.connections.merge(brokerId, 1L, Long::sum);
                    agg.totalConnections++;
                }
            } catch (Exception e) {
                log.warn("[ClusterInspection] scan sessionCache failed", e);
            }
        }
        if (subscriptionCache != null) {
            try (QueryCursor<Cache.Entry<String, Subscription>> cur =
                         subscriptionCache.query(new ScanQuery<String, Subscription>())) {
                for (Cache.Entry<String, Subscription> e : cur) {
                    Subscription sub = e.getValue();
                    if (sub == null || sub.getBrokerId() == null) continue;
                    agg.subscriptions.merge(sub.getBrokerId(), 1L, Long::sum);
                    agg.totalSubscriptions++;
                }
            } catch (Exception e) {
                log.warn("[ClusterInspection] scan subscriptionCache failed", e);
            }
        }
        return agg;
    }

    private static final class Aggregate {
        final Map<String, Long> connections = new LinkedHashMap<>();
        final Map<String, Long> subscriptions = new LinkedHashMap<>();
        long totalConnections;
        long totalSubscriptions;
    }

}
