package com.jmqtt.core.netty.event;

import io.netty.channel.Channel;

public interface ChannelEventListener {

    default void onChannelConnect(String remoteAddr, Channel channel) {

    }

    default void onChannelClose(String remoteAddr,Channel channel) {

    }

    default void onChannelIdle(String remoteAddr,Channel channel) {

    }

    default void onChannelException(String remoteAddr,Channel channel) {

    }
}
