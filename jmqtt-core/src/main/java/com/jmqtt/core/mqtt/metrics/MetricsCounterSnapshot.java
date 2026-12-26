package com.jmqtt.core.mqtt.metrics;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

/**
 * 消息统计计数快照（普通 POJO，禁止使用 Java record，避免 Ignite BinaryMarshaller 反序列化失败）。
 *
 * <p>同时承担两种角色：
 * <ol>
 *   <li>L2 持久化快照：作为 jmqtt-metrics 缓存的 Value，落 COLD 区，跨重启保留；</li>
 *   <li>增量载体：作为 {@link MetricsAccumulateProcessor} 的 delta 参数，在 Ignite 中原子累加。</li>
 * </ol>
 */
@Getter
@Setter
@NoArgsConstructor
public class MetricsCounterSnapshot implements Serializable {

    private static final long serialVersionUID = 1L;

    private long inboundMessages;
    private long inboundBytes;
    private long inboundQos0Messages;
    private long inboundQos1Messages;
    private long inboundQos2Messages;

    private long outboundMessages;
    private long outboundBytes;
    private long outboundQos0Messages;
    private long outboundQos1Messages;
    private long outboundQos2Messages;

    /** QoS 2 重发（existInboundMsg 分支），独立计数，不进上下行主速率 */
    private long dupInboundMessages;
    private long dupInboundBytes;
    /** 离线入队，独立计数，不混入下行速率 */
    private long offlineEnqueued;
    /** 重连补发，独立计数，是否并入下行由 MetricsConfig.includeResendInDownlink 决定 */
    private long resendMessages;
    private long resendBytes;

    /** 最近一次刷新的 1s 速率（随累计一并落盘，非累加字段，由 EntryProcessor 覆盖） */
    private long inboundMessagesPerSec;
    private long inboundBytesPerSec;
    private long inboundQos0Rate;
    private long inboundQos1Rate;
    private long inboundQos2Rate;
    private long outboundMessagesPerSec;
    private long outboundBytesPerSec;
    private long outboundQos0Rate;
    private long outboundQos1Rate;
    private long outboundQos2Rate;

    public void addInbound(int qos, long bytes) {
        inboundMessages++;
        inboundBytes += bytes;
        switch (qos) {
            case 0 -> inboundQos0Messages++;
            case 1 -> inboundQos1Messages++;
            case 2 -> inboundQos2Messages++;
            default -> {
            }
        }
    }

    public void addOutbound(int qos, long bytes) {
        outboundMessages++;
        outboundBytes += bytes;
        switch (qos) {
            case 0 -> outboundQos0Messages++;
            case 1 -> outboundQos1Messages++;
            case 2 -> outboundQos2Messages++;
            default -> {
            }
        }
    }

    public void addDupInbound(long bytes) {
        dupInboundMessages++;
        dupInboundBytes += bytes;
    }

    public void addOfflineEnqueued() {
        offlineEnqueued++;
    }

    public void addResend(long bytes) {
        resendMessages++;
        resendBytes += bytes;
    }

    /** 将 other 的各字段原子累加到当前快照（Ignite EntryProcessor 调用）。 */
    public void addAll(MetricsCounterSnapshot other) {
        if (other == null) {
            return;
        }
        inboundMessages += other.inboundMessages;
        inboundBytes += other.inboundBytes;
        inboundQos0Messages += other.inboundQos0Messages;
        inboundQos1Messages += other.inboundQos1Messages;
        inboundQos2Messages += other.inboundQos2Messages;
        outboundMessages += other.outboundMessages;
        outboundBytes += other.outboundBytes;
        outboundQos0Messages += other.outboundQos0Messages;
        outboundQos1Messages += other.outboundQos1Messages;
        outboundQos2Messages += other.outboundQos2Messages;
        dupInboundMessages += other.dupInboundMessages;
        dupInboundBytes += other.dupInboundBytes;
        offlineEnqueued += other.offlineEnqueued;
        resendMessages += other.resendMessages;
        resendBytes += other.resendBytes;
    }

    /** 返回当前快照与上一周期快照的差值，用于速率窗口与持久化增量 flush。 */
    public MetricsCounterSnapshot diff(MetricsCounterSnapshot prev) {
        MetricsCounterSnapshot d = new MetricsCounterSnapshot();
        if (prev == null) {
            d.addAll(this);
            return d;
        }
        d.inboundMessages = inboundMessages - prev.inboundMessages;
        d.inboundBytes = inboundBytes - prev.inboundBytes;
        d.inboundQos0Messages = inboundQos0Messages - prev.inboundQos0Messages;
        d.inboundQos1Messages = inboundQos1Messages - prev.inboundQos1Messages;
        d.inboundQos2Messages = inboundQos2Messages - prev.inboundQos2Messages;
        d.outboundMessages = outboundMessages - prev.outboundMessages;
        d.outboundBytes = outboundBytes - prev.outboundBytes;
        d.outboundQos0Messages = outboundQos0Messages - prev.outboundQos0Messages;
        d.outboundQos1Messages = outboundQos1Messages - prev.outboundQos1Messages;
        d.outboundQos2Messages = outboundQos2Messages - prev.outboundQos2Messages;
        d.dupInboundMessages = dupInboundMessages - prev.dupInboundMessages;
        d.dupInboundBytes = dupInboundBytes - prev.dupInboundBytes;
        d.offlineEnqueued = offlineEnqueued - prev.offlineEnqueued;
        d.resendMessages = resendMessages - prev.resendMessages;
        d.resendBytes = resendBytes - prev.resendBytes;
        return d;
    }

    public boolean isZero() {
        return inboundMessages == 0 && inboundBytes == 0 && inboundQos0Messages == 0
                && inboundQos1Messages == 0 && inboundQos2Messages == 0
                && outboundMessages == 0 && outboundBytes == 0 && outboundQos0Messages == 0
                && outboundQos1Messages == 0 && outboundQos2Messages == 0
                && dupInboundMessages == 0 && dupInboundBytes == 0
                && offlineEnqueued == 0 && resendMessages == 0 && resendBytes == 0;
    }

    /** 查询端按维度聚合：累计字段与速率字段一并求和（仅用于本地聚合结果，不写回 Ignite）。 */
    public void mergeFrom(MetricsCounterSnapshot o) {
        addAll(o);
        if (o == null) {
            return;
        }
        inboundMessagesPerSec += o.inboundMessagesPerSec;
        inboundBytesPerSec += o.inboundBytesPerSec;
        inboundQos0Rate += o.inboundQos0Rate;
        inboundQos1Rate += o.inboundQos1Rate;
        inboundQos2Rate += o.inboundQos2Rate;
        outboundMessagesPerSec += o.outboundMessagesPerSec;
        outboundBytesPerSec += o.outboundBytesPerSec;
        outboundQos0Rate += o.outboundQos0Rate;
        outboundQos1Rate += o.outboundQos1Rate;
        outboundQos2Rate += o.outboundQos2Rate;
    }

    /** 将当前 1s 速率写入快照的速率字段（不参与 delta 累加）。 */
    public MetricsCounterSnapshot withRates(MetricsCounterSnapshot rate) {
        if (rate != null) {
            this.inboundMessagesPerSec = rate.getInboundMessages();
            this.inboundBytesPerSec = rate.getInboundBytes();
            this.inboundQos0Rate = rate.getInboundQos0Messages();
            this.inboundQos1Rate = rate.getInboundQos1Messages();
            this.inboundQos2Rate = rate.getInboundQos2Messages();
            this.outboundMessagesPerSec = rate.getOutboundMessages();
            this.outboundBytesPerSec = rate.getOutboundBytes();
            this.outboundQos0Rate = rate.getOutboundQos0Messages();
            this.outboundQos1Rate = rate.getOutboundQos1Messages();
            this.outboundQos2Rate = rate.getOutboundQos2Messages();
        }
        return this;
    }

    public long getTotalMessages() {
        return inboundMessages + outboundMessages;
    }

    public long getTotalBytes() {
        return inboundBytes + outboundBytes;
    }
}
