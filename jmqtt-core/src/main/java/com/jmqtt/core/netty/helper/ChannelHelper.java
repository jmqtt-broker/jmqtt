package com.jmqtt.core.netty.helper;


import com.jmqtt.core.cluster.IpMatcher;
import io.netty.channel.Channel;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.net.SocketAddress;

@Slf4j
public class ChannelHelper {

    public static String getRemoteAddr(Channel channel) {
        if (channel != null) {
            SocketAddress remote = channel.remoteAddress();
            String addr = remote != null ? remote.toString() : "";
            if (!addr.isEmpty()) {
                int index = addr.lastIndexOf("/");
                if (index >= 0) {
                    return addr.substring(index + 1);
                }
                return addr;
            }
        }
        return "";
    }

    /** 提取纯 IP（不含端口），IPv4/IPv6 均适用，供黑名单精确/CIDR 匹配 */
    public static String getRemoteIp(Channel channel) {
        if (channel == null) {
            return "";
        }
        SocketAddress remote = channel.remoteAddress();
        if (remote instanceof InetSocketAddress inet) {
            return inet.getAddress() != null ? inet.getAddress().getHostAddress() : "";
        }
        return IpMatcher.normalizeIp(getRemoteAddr(channel));
    }

}
