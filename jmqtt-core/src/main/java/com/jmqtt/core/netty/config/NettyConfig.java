package com.jmqtt.core.netty.config;

import com.jmqtt.core.config.LocalConfig;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@LocalConfig
public class NettyConfig {
    private int tcpBackLog = 8192;
    private Boolean noDelay = true;
    private Boolean soKeepAlive = true;
    private int tcpSndBuf = 65536;
    private int tcpRcvBuf = 65536;
    private Boolean useEpoll = true;
    private Boolean pooledByteBufAllocatorEnable = true;

    private Boolean enableTcp = true;
    private int tcpPort = 1883;

    private Boolean enableWebsocket = true;
    private int websocketPort = 1884;

    private Boolean enableSslTcp = true;
    private int sslTcpPort = 8883;

    private Boolean enableSslWebsocket = true;
    private int sslWebsocketPort = 8884;

    private Boolean enableQuic = false;
    private int quicPort = 14567;

    private TLS tls;

}
