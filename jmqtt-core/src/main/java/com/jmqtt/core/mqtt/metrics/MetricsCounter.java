package com.jmqtt.core.mqtt.metrics;

import java.util.concurrent.atomic.LongAdder;

/**
 * L1 本地无锁累加器：热路径每次 PUBLISH 仅做 1~2 次 LongAdder.add，零 Ignite I/O。
 * 不使用 synchronized / ThreadLocal（AGENTS.md 红线）。
 */
public final class MetricsCounter {

    private final LongAdder inboundMessages = new LongAdder();
    private final LongAdder inboundBytes = new LongAdder();
    private final LongAdder inboundQos0Messages = new LongAdder();
    private final LongAdder inboundQos1Messages = new LongAdder();
    private final LongAdder inboundQos2Messages = new LongAdder();

    private final LongAdder outboundMessages = new LongAdder();
    private final LongAdder outboundBytes = new LongAdder();
    private final LongAdder outboundQos0Messages = new LongAdder();
    private final LongAdder outboundQos1Messages = new LongAdder();
    private final LongAdder outboundQos2Messages = new LongAdder();

    private final LongAdder dupInboundMessages = new LongAdder();
    private final LongAdder dupInboundBytes = new LongAdder();
    private final LongAdder offlineEnqueued = new LongAdder();
    private final LongAdder resendMessages = new LongAdder();
    private final LongAdder resendBytes = new LongAdder();

    public void addInbound(int qos, long bytes) {
        inboundMessages.increment();
        inboundBytes.add(bytes);
        switch (qos) {
            case 0 -> inboundQos0Messages.increment();
            case 1 -> inboundQos1Messages.increment();
            case 2 -> inboundQos2Messages.increment();
            default -> {
            }
        }
    }

    public void addOutbound(int qos, long bytes) {
        outboundMessages.increment();
        outboundBytes.add(bytes);
        switch (qos) {
            case 0 -> outboundQos0Messages.increment();
            case 1 -> outboundQos1Messages.increment();
            case 2 -> outboundQos2Messages.increment();
            default -> {
            }
        }
    }

    public void addDupInbound(long bytes) {
        dupInboundMessages.increment();
        dupInboundBytes.add(bytes);
    }

    public void addOfflineEnqueued() {
        offlineEnqueued.increment();
    }

    public void addResend(long bytes) {
        resendMessages.increment();
        resendBytes.add(bytes);
    }

    /** 启动时用 COLD 区持久化累计填充基线，保证后续 delta 只 flush 重启后的增量。 */
    public void seed(MetricsCounterSnapshot s) {
        if (s == null) {
            return;
        }
        inboundMessages.add(s.getInboundMessages());
        inboundBytes.add(s.getInboundBytes());
        inboundQos0Messages.add(s.getInboundQos0Messages());
        inboundQos1Messages.add(s.getInboundQos1Messages());
        inboundQos2Messages.add(s.getInboundQos2Messages());
        outboundMessages.add(s.getOutboundMessages());
        outboundBytes.add(s.getOutboundBytes());
        outboundQos0Messages.add(s.getOutboundQos0Messages());
        outboundQos1Messages.add(s.getOutboundQos1Messages());
        outboundQos2Messages.add(s.getOutboundQos2Messages());
        dupInboundMessages.add(s.getDupInboundMessages());
        dupInboundBytes.add(s.getDupInboundBytes());
        offlineEnqueued.add(s.getOfflineEnqueued());
        resendMessages.add(s.getResendMessages());
        resendBytes.add(s.getResendBytes());
    }

    public MetricsCounterSnapshot snapshot() {
        MetricsCounterSnapshot s = new MetricsCounterSnapshot();
        s.setInboundMessages(inboundMessages.sum());
        s.setInboundBytes(inboundBytes.sum());
        s.setInboundQos0Messages(inboundQos0Messages.sum());
        s.setInboundQos1Messages(inboundQos1Messages.sum());
        s.setInboundQos2Messages(inboundQos2Messages.sum());
        s.setOutboundMessages(outboundMessages.sum());
        s.setOutboundBytes(outboundBytes.sum());
        s.setOutboundQos0Messages(outboundQos0Messages.sum());
        s.setOutboundQos1Messages(outboundQos1Messages.sum());
        s.setOutboundQos2Messages(outboundQos2Messages.sum());
        s.setDupInboundMessages(dupInboundMessages.sum());
        s.setDupInboundBytes(dupInboundBytes.sum());
        s.setOfflineEnqueued(offlineEnqueued.sum());
        s.setResendMessages(resendMessages.sum());
        s.setResendBytes(resendBytes.sum());
        return s;
    }
}
