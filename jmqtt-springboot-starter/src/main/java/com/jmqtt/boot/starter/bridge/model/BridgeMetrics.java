package com.jmqtt.boot.starter.bridge.model;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicLong;

/** 桥接器运行态统计（节点本地内存，不持久化） */
@Getter
@Setter
public class BridgeMetrics implements Serializable {

    private static final long serialVersionUID = 1L;

    private final AtomicLong success = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong retried = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private volatile String status = "STOPPED";
    private volatile String lastError;
    private volatile long lastConnectedAt;
    private volatile int backlog;

    public void reset() {
        success.set(0);
        failed.set(0);
        retried.set(0);
        dropped.set(0);
        lastError = null;
        lastConnectedAt = 0;
    }
}
