package com.jmqtt.core.mqtt.timer;

@FunctionalInterface
public interface TaskHandler {
    void handle(ScheduleTask task) throws Exception;
}
