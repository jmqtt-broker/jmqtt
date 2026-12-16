package com.jmqtt.core.cluster;

import org.apache.ignite.IgniteLogger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Slf4jIgniteLogger implements IgniteLogger {

    private final Logger delegate;

    public Slf4jIgniteLogger(Class<?> cls) {
        this.delegate = LoggerFactory.getLogger(cls);
    }

    public Slf4jIgniteLogger(String name) {
        this.delegate = LoggerFactory.getLogger(name);
    }

    @Override public boolean isTraceEnabled() { return delegate.isTraceEnabled(); }
    @Override public boolean isDebugEnabled() { return delegate.isDebugEnabled(); }
    @Override public boolean isInfoEnabled()  { return delegate.isInfoEnabled(); }
    @Override public boolean isQuiet()        { return false; }

    @Override public void trace(String msg) { delegate.trace(msg); }
    @Override public void debug(String msg) { delegate.debug(msg); }
    @Override public void info(String msg)  { delegate.info(msg); }
    @Override public void warning(String msg, Throwable t) { delegate.warn(msg, t); }
    @Override public void error(String msg, Throwable t)    { delegate.error(msg, t); }

    @Override public String fileName() { return delegate.getName(); }

    @Override public IgniteLogger getLogger(Object cls) {
        if (cls instanceof Class) {
            return new Slf4jIgniteLogger((Class<?>) cls);
        }
        return new Slf4jIgniteLogger(String.valueOf(cls));
    }
}
