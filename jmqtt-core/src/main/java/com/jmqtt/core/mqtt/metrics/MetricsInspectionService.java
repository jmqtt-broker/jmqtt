package com.jmqtt.core.mqtt.metrics;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;

import javax.cache.Cache;
import java.util.*;
import java.util.stream.Collectors;

/**
 * 消息统计查询门面：面向控制台「消息统计」与 Dashboard。
 *
 * <p>速率与累计分离：累计与最近一次刷新速率来自 COLD 区 jmqtt-metrics；
 * 60s 趋势来自 VOLATILE 区 jmqtt-metrics-trend（仅节点级、按在线节点槽位对齐求和）。
 * 集群累计包含已下线节点的历史数据，速率只统计在线节点。
 */
@Slf4j
public final class MetricsInspectionService {

    private MetricsInspectionService() {
    }

    @Data
    public static class CounterVO {
        private long totalMessages;
        private long totalBytes;
        private long messagesPerSec;
        private long bytesPerSec;
        private long qos0Messages;
        private long qos1Messages;
        private long qos2Messages;
        private long qos0Rate;
        private long qos1Rate;
        private long qos2Rate;
        private long dupInboundMessages;
        private long dupInboundBytes;
        private long offlineEnqueued;
        private long resendMessages;
        private long resendBytes;
    }

    @Data
    public static class DirectionVO {
        private CounterVO inbound = new CounterVO();
        private CounterVO outbound = new CounterVO();
    }

    @Data
    public static class TrendPointVO {
        private long inboundMessagesPerSec;
        private long inboundBytesPerSec;
        private long outboundMessagesPerSec;
        private long outboundBytesPerSec;
    }

    @Data
    public static class OverviewVO {
        private String scope;
        private int onlineNodes;
        private DirectionVO total = new DirectionVO();
        private List<TrendPointVO> trends = new ArrayList<>();
    }

    @Data
    public static class NodeMetricsVO {
        private String brokerId;
        private boolean online;
        private boolean local;
        private DirectionVO metrics = new DirectionVO();
    }

    @Data
    public static class NodeDetailVO {
        private NodeMetricsVO metrics;
        private List<TrendPointVO> trends = new ArrayList<>();
    }

    @Data
    public static class ClientMetricsVO {
        private String clientId;
        private int onlineNodes;
        private DirectionVO metrics = new DirectionVO();
    }

    @Data
    public static class SubscriptionMetricsVO {
        private String clientId;
        private String topic;
        private int onlineNodes;
        private DirectionVO metrics = new DirectionVO();
    }

    @Data
    public static class MetricsPageVO<T> {
        private List<T> items = new ArrayList<>();
        private long total;
        private int page;
        private int pageSize;

        public static <T> MetricsPageVO<T> of(List<T> items, long total, int page, int pageSize) {
            MetricsPageVO<T> vo = new MetricsPageVO<>();
            vo.setItems(items);
            vo.setTotal(total);
            vo.setPage(page);
            vo.setPageSize(pageSize);
            return vo;
        }
    }

    // -------------------------------------------------------------------------
    // 总览与趋势
    // -------------------------------------------------------------------------

    public static OverviewVO overview(String scope) {
        OverviewVO vo = new OverviewVO();
        boolean cluster = !"local".equalsIgnoreCase(scope);
        vo.setScope(cluster ? "cluster" : "local");
        Set<String> online = onlineBrokerIds();
        vo.setOnlineNodes(online.size());
        String localBrokerId = JmqttCluster.getLocalBrokerId();
        MessageMetricsCollector collector = MessageMetricsCollector.getInstance();

        if (!cluster) {
            MetricsCounterSnapshot total = new MetricsCounterSnapshot();
            total.mergeFrom(collector.nodeTotal());
            total.withRates(collector.nodeRate());
            vo.setTotal(toDirection(total));
            vo.setTrends(toTrendPoints(collector.nodeTrend()));
            return vo;
        }

        MetricsCounterSnapshot total = new MetricsCounterSnapshot();
        for (Cache.Entry<String, MetricsCounterSnapshot> e : collector.scanPersisted()) {
            String key = e.getKey();
            if (key.startsWith("node:") && !key.equals("node:" + localBrokerId) && e.getValue() != null) {
                total.mergeFrom(e.getValue());
            }
        }
        // 本节点用实时内存累计与 1s 速率替代最近一次 flush 快照，避免 5s 周期内的滞后
        total.mergeFrom(collector.nodeTotal().withRates(collector.nodeRate()));
        vo.setTotal(toDirection(total));
        vo.setTrends(clusterTrends(online, localBrokerId));
        return vo;
    }

    private static List<TrendPointVO> clusterTrends(Set<String> online, String localBrokerId) {
        List<MetricsCounterSnapshot> sum = new ArrayList<>();
        for (MetricsTrendSnapshot trend : MessageMetricsCollector.getInstance().scanTrends()) {
            if (trend == null || trend.getBrokerId() == null || !online.contains(trend.getBrokerId())) {
                continue;
            }
            List<MetricsCounterSnapshot> points = trend.getPoints();
            if (points == null) {
                continue;
            }
            if (trend.getBrokerId().equals(localBrokerId)) {
                // 本地节点趋势直接取内存最新槽位，避免 VOLATILE 缓存写入间隔带来的滞后
                points = MessageMetricsCollector.getInstance().nodeTrend();
            }
            for (int i = 0; i < points.size(); i++) {
                while (sum.size() <= i) {
                    sum.add(new MetricsCounterSnapshot());
                }
                sum.get(i).mergeFrom(points.get(i));
            }
        }
        return toTrendPoints(sum);
    }

    private static List<TrendPointVO> toTrendPoints(List<MetricsCounterSnapshot> points) {
        List<TrendPointVO> result = new ArrayList<>(points.size());
        for (MetricsCounterSnapshot p : points) {
            TrendPointVO t = new TrendPointVO();
            t.setInboundMessagesPerSec(p.getInboundMessagesPerSec() > 0
                    ? p.getInboundMessagesPerSec() : p.getInboundMessages());
            t.setInboundBytesPerSec(p.getInboundBytesPerSec() > 0
                    ? p.getInboundBytesPerSec() : p.getInboundBytes());
            t.setOutboundMessagesPerSec(p.getOutboundMessagesPerSec() > 0
                    ? p.getOutboundMessagesPerSec() : p.getOutboundMessages());
            t.setOutboundBytesPerSec(p.getOutboundBytesPerSec() > 0
                    ? p.getOutboundBytesPerSec() : p.getOutboundBytes());
            result.add(t);
        }
        return result;
    }

    // -------------------------------------------------------------------------
    // 节点维度
    // -------------------------------------------------------------------------

    public static List<NodeMetricsVO> nodes() {
        Set<String> online = onlineBrokerIds();
        String localBrokerId = JmqttCluster.getLocalBrokerId();
        Map<String, MetricsCounterSnapshot> byBroker = new LinkedHashMap<>();
        for (Cache.Entry<String, MetricsCounterSnapshot> e : MessageMetricsCollector.getInstance().scanPersisted()) {
            if (e.getKey().startsWith("node:") && e.getValue() != null) {
                String brokerId = e.getKey().substring("node:".length());
                byBroker.merge(brokerId, e.getValue(), (a, b) -> {
                    a.mergeFrom(b);
                    return a;
                });
            }
        }
        List<NodeMetricsVO> result = new ArrayList<>(byBroker.size());
        for (Map.Entry<String, MetricsCounterSnapshot> e : byBroker.entrySet()) {
            String brokerId = e.getKey();
            MetricsCounterSnapshot snap = e.getValue();
            boolean isLocal = brokerId.equals(localBrokerId);
            if (isLocal && online.contains(brokerId)) {
                snap = new MetricsCounterSnapshot();
                snap.mergeFrom(MessageMetricsCollector.getInstance().nodeTotal());
                snap.withRates(MessageMetricsCollector.getInstance().nodeRate());
            }
            NodeMetricsVO vo = new NodeMetricsVO();
            vo.setBrokerId(brokerId);
            vo.setOnline(online.contains(brokerId));
            vo.setLocal(isLocal);
            vo.setMetrics(toDirection(snap));
            result.add(vo);
        }
        result.sort(Comparator.comparing(NodeMetricsVO::isOnline, Comparator.reverseOrder())
                .thenComparing(NodeMetricsVO::getBrokerId));
        return result;
    }

    public static NodeDetailVO nodeDetail(String brokerId) {
        Set<String> online = onlineBrokerIds();
        String localBrokerId = JmqttCluster.getLocalBrokerId();
        MetricsCounterSnapshot found = null;
        for (Cache.Entry<String, MetricsCounterSnapshot> e : MessageMetricsCollector.getInstance().scanPersisted()) {
            if (e.getKey().equals("node:" + brokerId)) {
                found = e.getValue();
                break;
            }
        }
        if (found == null) {
            return null;
        }
        boolean isLocal = brokerId.equals(localBrokerId);
        if (isLocal && online.contains(brokerId)) {
            found = new MetricsCounterSnapshot();
            found.mergeFrom(MessageMetricsCollector.getInstance().nodeTotal());
            found.withRates(MessageMetricsCollector.getInstance().nodeRate());
        }
        NodeMetricsVO node = new NodeMetricsVO();
        node.setBrokerId(brokerId);
        node.setOnline(online.contains(brokerId));
        node.setLocal(isLocal);
        node.setMetrics(toDirection(found));

        NodeDetailVO detail = new NodeDetailVO();
        detail.setMetrics(node);
        List<MetricsCounterSnapshot> points = null;
        if (isLocal && online.contains(brokerId)) {
            points = MessageMetricsCollector.getInstance().nodeTrend();
        } else {
            for (MetricsTrendSnapshot t : MessageMetricsCollector.getInstance().scanTrends()) {
                if (brokerId.equals(t.getBrokerId())) {
                    points = t.getPoints();
                    break;
                }
            }
        }
        if (points != null) {
            detail.setTrends(toTrendPoints(points));
        }
        return detail;
    }

    // -------------------------------------------------------------------------
    // 客户端维度
    // -------------------------------------------------------------------------

    public static MetricsPageVO<ClientMetricsVO> clients(int page, int pageSize, String keyword, String sortBy) {
        int safePage = Math.max(page, 1);
        int safeSize = pageSize <= 0 ? 10 : Math.min(pageSize, 100);
        Set<String> online = onlineBrokerIds();
        String localBrokerId = JmqttCluster.getLocalBrokerId();
        MessageMetricsCollector collector = MessageMetricsCollector.getInstance();
        Map<String, Aggregation> agg = new LinkedHashMap<>();
        for (Cache.Entry<String, MetricsCounterSnapshot> e : collector.scanPersisted()) {
            String key = e.getKey();
            if (!key.startsWith("client:") || e.getValue() == null) {
                continue;
            }
            int idx = key.indexOf(':', "client:".length());
            if (idx < 0) {
                continue;
            }
            String brokerId = key.substring("client:".length(), idx);
            String clientId = key.substring(idx + 1);
            MetricsCounterSnapshot snap = e.getValue();
            if (brokerId.equals(localBrokerId)) {
                MetricsCounterSnapshot live = collector.localClientSnapshot(clientId);
                if (live != null) {
                    snap = live;
                }
            }
            agg.computeIfAbsent(clientId, k -> new Aggregation(online)).add(brokerId, snap);
        }
        String kw = StrUtil.isBlank(keyword) ? null : keyword.trim().toLowerCase(Locale.ROOT);
        List<ClientMetricsVO> all = new ArrayList<>();
        for (Map.Entry<String, Aggregation> e : agg.entrySet()) {
            String clientId = e.getKey();
            if (kw != null && !clientId.toLowerCase(Locale.ROOT).contains(kw)) {
                continue;
            }
            Aggregation a = e.getValue();
            ClientMetricsVO vo = new ClientMetricsVO();
            vo.setClientId(clientId);
            vo.setOnlineNodes(a.onlineNodeCount);
            vo.setMetrics(toDirection(a.total));
            all.add(vo);
        }
        all.sort(clientComparator(sortBy));
        return MetricsPageVO.of(slice(all, safePage, safeSize), all.size(), safePage, safeSize);
    }

    /** 客户端统计不存在时返回全零 VO，保证详情页始终能渲染真实统计卡片而不是报错。 */
    public static ClientMetricsVO clientDetail(String clientId) {
        Set<String> online = onlineBrokerIds();
        String localBrokerId = JmqttCluster.getLocalBrokerId();
        MessageMetricsCollector collector = MessageMetricsCollector.getInstance();
        Aggregation a = new Aggregation(online);
        MetricsCounterSnapshot live = collector.localClientSnapshot(clientId);
        for (Cache.Entry<String, MetricsCounterSnapshot> e : collector.scanPersisted()) {
            String key = e.getKey();
            if (!key.startsWith("client:") || e.getValue() == null) {
                continue;
            }
            int idx = key.indexOf(':', "client:".length());
            if (idx < 0 || !clientId.equals(key.substring(idx + 1))) {
                continue;
            }
            String brokerId = key.substring("client:".length(), idx);
            if (brokerId.equals(localBrokerId) && live != null) {
                // 本节点改由下方实时内存快照替代，避免重复累加
                continue;
            }
            a.add(brokerId, e.getValue());
        }
        if (live != null) {
            a.add(localBrokerId, live);
        }
        ClientMetricsVO vo = new ClientMetricsVO();
        vo.setClientId(clientId);
        vo.setOnlineNodes(a.onlineNodeCount);
        vo.setMetrics(toDirection(a.total));
        return vo;
    }

    private static Comparator<ClientMetricsVO> clientComparator(String sortBy) {
        Comparator<ClientMetricsVO> base = Comparator.comparing(ClientMetricsVO::getClientId);
        String s = sortBy == null ? "totalMessages" : sortBy;
        return switch (s) {
            case "totalBytes" -> Comparator.comparingLong((ClientMetricsVO v) ->
                    v.getMetrics().getInbound().getTotalBytes() + v.getMetrics().getOutbound().getTotalBytes()).reversed().thenComparing(base);
            case "inboundMessages" -> Comparator.comparingLong((ClientMetricsVO v) ->
                    v.getMetrics().getInbound().getTotalMessages()).reversed().thenComparing(base);
            case "outboundMessages" -> Comparator.comparingLong((ClientMetricsVO v) ->
                    v.getMetrics().getOutbound().getTotalMessages()).reversed().thenComparing(base);
            case "inboundBytes" -> Comparator.comparingLong((ClientMetricsVO v) ->
                    v.getMetrics().getInbound().getTotalBytes()).reversed().thenComparing(base);
            case "outboundBytes" -> Comparator.comparingLong((ClientMetricsVO v) ->
                    v.getMetrics().getOutbound().getTotalBytes()).reversed().thenComparing(base);
            case "messagesPerSec" -> Comparator.comparingLong((ClientMetricsVO v) ->
                    v.getMetrics().getInbound().getMessagesPerSec() + v.getMetrics().getOutbound().getMessagesPerSec())
                    .reversed().thenComparing(base);
            default -> Comparator.comparingLong((ClientMetricsVO v) ->
                    v.getMetrics().getInbound().getTotalMessages() + v.getMetrics().getOutbound().getTotalMessages())
                    .reversed().thenComparing(base);
        };
    }

    // -------------------------------------------------------------------------
    // 订阅维度
    // -------------------------------------------------------------------------

    public static MetricsPageVO<SubscriptionMetricsVO> subscriptions(
            int page, int pageSize, String clientId, String topic, String sortBy) {
        int safePage = Math.max(page, 1);
        int safeSize = pageSize <= 0 ? 10 : Math.min(pageSize, 100);
        Set<String> online = onlineBrokerIds();
        String clientKw = StrUtil.isBlank(clientId) ? null : clientId.trim().toLowerCase(Locale.ROOT);
        String topicKw = StrUtil.isBlank(topic) ? null : topic.trim().toLowerCase(Locale.ROOT);
        Map<String, Aggregation> agg = new LinkedHashMap<>();
        for (Cache.Entry<String, MetricsCounterSnapshot> e : MessageMetricsCollector.getInstance().scanPersisted()) {
            String key = e.getKey();
            if (!key.startsWith("sub:") || e.getValue() == null) {
                continue;
            }
            int idx = key.indexOf(':', "sub:".length());
            if (idx < 0) {
                continue;
            }
            String brokerId = key.substring("sub:".length(), idx);
            String rest = key.substring(idx + 1);
            int sep = rest.indexOf(':');
            if (sep < 0) {
                continue;
            }
            String cid = rest.substring(0, sep);
            String tp = rest.substring(sep + 1);
            if (clientKw != null && !cid.toLowerCase(Locale.ROOT).contains(clientKw)) {
                continue;
            }
            if (topicKw != null && !tp.toLowerCase(Locale.ROOT).contains(topicKw)) {
                continue;
            }
            agg.computeIfAbsent(cid + ":" + tp, k -> new Aggregation(online)).add(brokerId, e.getValue());
        }
        List<SubscriptionMetricsVO> all = new ArrayList<>(agg.size());
        for (Map.Entry<String, Aggregation> e : agg.entrySet()) {
            Aggregation a = e.getValue();
            SubscriptionMetricsVO vo = new SubscriptionMetricsVO();
            vo.setClientId(e.getKey().substring(0, e.getKey().indexOf(':')));
            vo.setTopic(e.getKey().substring(e.getKey().indexOf(':') + 1));
            vo.setOnlineNodes(a.onlineNodeCount);
            vo.setMetrics(toDirection(a.total));
            all.add(vo);
        }
        String s = sortBy == null ? "outboundMessages" : sortBy;
        Comparator<SubscriptionMetricsVO> base = Comparator.comparing(SubscriptionMetricsVO::getClientId)
                .thenComparing(SubscriptionMetricsVO::getTopic);
        Comparator<SubscriptionMetricsVO> cmp = "outboundBytes".equals(s)
                ? Comparator.comparingLong((SubscriptionMetricsVO v) -> v.getMetrics().getOutbound().getTotalBytes()).reversed().thenComparing(base)
                : Comparator.comparingLong((SubscriptionMetricsVO v) -> v.getMetrics().getOutbound().getTotalMessages()).reversed().thenComparing(base);
        all.sort(cmp);
        return MetricsPageVO.of(slice(all, safePage, safeSize), all.size(), safePage, safeSize);
    }

    /** 供订阅管理列表 join：一次性扫描并按 clientId:topic 聚合全部订阅统计（无分页限制）。 */
    public static Map<String, DirectionVO> subscriptionMetricsMap() {
        Set<String> online = onlineBrokerIds();
        Map<String, Aggregation> agg = new LinkedHashMap<>();
        for (Cache.Entry<String, MetricsCounterSnapshot> e : MessageMetricsCollector.getInstance().scanPersisted()) {
            String key = e.getKey();
            if (!key.startsWith("sub:") || e.getValue() == null) {
                continue;
            }
            int idx = key.indexOf(':', "sub:".length());
            if (idx < 0) {
                continue;
            }
            String brokerId = key.substring("sub:".length(), idx);
            String rest = key.substring(idx + 1);
            int sep = rest.indexOf(':');
            if (sep < 0) {
                continue;
            }
            agg.computeIfAbsent(rest, k -> new Aggregation(online)).add(brokerId, e.getValue());
        }
        Map<String, DirectionVO> result = new LinkedHashMap<>(agg.size());
        agg.forEach((k, v) -> result.put(k, toDirection(v.total)));
        return result;
    }

    private static <T> List<T> slice(List<T> all, int page, int pageSize) {
        int from = Math.min((page - 1) * pageSize, all.size());
        int to = Math.min(from + pageSize, all.size());
        return new ArrayList<>(all.subList(from, to));
    }

    private static final class Aggregation {
        final MetricsCounterSnapshot total = new MetricsCounterSnapshot();
        final Set<String> online;
        final Set<String> seenOnline = new HashSet<>();
        int onlineNodeCount;

        Aggregation(Set<String> online) {
            this.online = online;
        }

        void add(String brokerId, MetricsCounterSnapshot snap) {
            total.mergeFrom(snap);
            if (seenOnline.add(brokerId) && online.contains(brokerId)) {
                onlineNodeCount++;
            }
        }
    }

    // -------------------------------------------------------------------------
    // 通用转换与重置
    // -------------------------------------------------------------------------

    private static DirectionVO toDirection(MetricsCounterSnapshot snap) {
        boolean includeResend = false;
        try {
            BrokerConfig.MetricsConfig cfg = JmqttContext.getJmqttConfig() == null
                    ? null : JmqttContext.getJmqttConfig().getBroker().getMetrics();
            includeResend = cfg != null && cfg.isIncludeResendInDownlink();
        } catch (Exception ignored) {
        }
        DirectionVO vo = new DirectionVO();
        long resendMsg = includeResend ? snap.getResendMessages() : 0;
        long resendBytes = includeResend ? snap.getResendBytes() : 0;

        CounterVO in = vo.getInbound();
        in.setTotalMessages(snap.getInboundMessages());
        in.setTotalBytes(snap.getInboundBytes());
        in.setMessagesPerSec(snap.getInboundMessagesPerSec());
        in.setBytesPerSec(snap.getInboundBytesPerSec());
        in.setQos0Messages(snap.getInboundQos0Messages());
        in.setQos1Messages(snap.getInboundQos1Messages());
        in.setQos2Messages(snap.getInboundQos2Messages());
        in.setQos0Rate(snap.getInboundQos0Rate());
        in.setQos1Rate(snap.getInboundQos1Rate());
        in.setQos2Rate(snap.getInboundQos2Rate());
        in.setDupInboundMessages(snap.getDupInboundMessages());
        in.setDupInboundBytes(snap.getDupInboundBytes());
        in.setOfflineEnqueued(snap.getOfflineEnqueued());

        CounterVO out = vo.getOutbound();
        out.setTotalMessages(snap.getOutboundMessages() + resendMsg);
        out.setTotalBytes(snap.getOutboundBytes() + resendBytes);
        out.setMessagesPerSec(snap.getOutboundMessagesPerSec());
        out.setBytesPerSec(snap.getOutboundBytesPerSec());
        out.setQos0Messages(snap.getOutboundQos0Messages());
        out.setQos1Messages(snap.getOutboundQos1Messages());
        out.setQos2Messages(snap.getOutboundQos2Messages());
        out.setQos0Rate(snap.getOutboundQos0Rate());
        out.setQos1Rate(snap.getOutboundQos1Rate());
        out.setQos2Rate(snap.getOutboundQos2Rate());
        out.setResendMessages(snap.getResendMessages());
        out.setResendBytes(snap.getResendBytes());
        return vo;
    }

    public static void reset(String scope) {
        if ("local".equalsIgnoreCase(scope)) {
            MessageMetricsCollector.getInstance().resetLocal();
        } else {
            MessageMetricsCollector.getInstance().resetCluster();
        }
    }

    private static Set<String> onlineBrokerIds() {
        Ignite ignite = JmqttCluster.getCluster();
        if (ignite == null) {
            return Set.of();
        }
        try {
            return ignite.cluster().nodes().stream()
                    .map(n -> String.valueOf(n.consistentId()))
                    .collect(Collectors.toSet());
        } catch (Exception e) {
            log.debug("[Metrics] get online nodes failed", e);
            return Set.of();
        }
    }
}
