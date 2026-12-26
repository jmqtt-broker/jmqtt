package com.jmqtt.core.netty;

import com.jmqtt.core.common.Control;
import com.jmqtt.core.netty.event.ChannelEvent;
import com.jmqtt.core.netty.event.ChannelEventListener;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.LinkedBlockingQueue;

@Slf4j
public class ChannelEventExecutor implements Runnable, Control {

    private final LinkedBlockingQueue<ChannelEvent> eventQueue;
    private final ChannelEventListener listener;
    private Thread eventPollThread;

    public ChannelEventExecutor(ChannelEventListener channelEventListener) {
        this.eventQueue = new LinkedBlockingQueue<>();
        this.listener = channelEventListener;
    }

    public void putEvent(final ChannelEvent channelEvent) {
        if (this.eventQueue.size() <= 100000) {
            this.eventQueue.add(channelEvent);
        } else {
            log.warn("the event queue is full: {}. drop the latest event: {}", this.eventQueue.size(), channelEvent.toString());
        }
    }

    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                ChannelEvent event = this.eventQueue.take();
                if (listener != null) {
                    switch (event.getEventType()) {
                        case CONNECT:
                            listener.onChannelConnect(event.getRemoteAddr(), event.getChannel());
                            break;
                        case CLOSE:
                            listener.onChannelClose(event.getRemoteAddr(), event.getChannel());
                            break;
                        case EXCEPTION:
                            listener.onChannelException(event.getRemoteAddr(), event.getChannel());
                            break;
                        case IDLE:
                            listener.onChannelIdle(event.getRemoteAddr(), event.getChannel());
                            break;
                        default:
                            break;
                    }
                }
            } catch (InterruptedException e) {
                log.info("ChannelEvent interrupted.");
                break;
            } catch (Throwable t) {
                log.warn("ChannelEvent exception.", t);
            }
        }
    }

    @Override
    public void start() {
        eventPollThread = Thread.startVirtualThread(this);
    }

    /** 事件队列是否为空，供停机时等待 CLOSE 事件处理完成 */
    public boolean isEmpty() {
        return eventQueue.isEmpty();
    }

    @Override
    public void stop() {
        eventPollThread.interrupt();
        log.info("ChannelEventExecutor stoped.");
    }
}
