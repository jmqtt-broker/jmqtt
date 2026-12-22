package com.jmqtt.core.netty.config;

import com.jmqtt.core.config.LocalConfig;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Netty 网络参数。
 * <p>仅 TCP 连接级 socket 选项纳入集群全局配置动态同步；端口、启用开关、线程模型、
 * 内存分配器与 QUIC 传输参数均为节点级启动期配置，用 {@link LocalConfig} 标记排除全局同步。
 */
@Getter
@Setter
@NoArgsConstructor
public class NettyConfig {
    /** 服务端监听队列长度，绑定时确定，需重启生效（节点级） */
    @LocalConfig
    private int tcpBackLog = 8192;
    /** 新连接禁用 Nagle 算法，动态生效 */
    private Boolean noDelay = true;
    /** 新连接开启 TCP 心跳保活，动态生效 */
    private Boolean soKeepAlive = true;
    /** 新连接发送缓冲（字节），动态生效 */
    private int tcpSndBuf = 65536;
    /** 新连接接收缓冲（字节），动态生效 */
    private int tcpRcvBuf = 65536;
    /** EventLoop 模型在构造时选定，需重启生效（节点级） */
    @LocalConfig
    private Boolean useEpoll = true;
    /** 新连接使用池化 ByteBuf 分配器，动态生效 */
    private Boolean pooledByteBufAllocatorEnable = true;

    @LocalConfig
    private Boolean enableTcp = true;
    @LocalConfig
    private int tcpPort = 1883;

    @LocalConfig
    private Boolean enableWebsocket = true;
    @LocalConfig
    private int websocketPort = 1884;

    @LocalConfig
    private Boolean enableSslTcp = true;
    @LocalConfig
    private int sslTcpPort = 8883;

    @LocalConfig
    private Boolean enableSslWebsocket = true;
    @LocalConfig
    private int sslWebsocketPort = 8884;

    @LocalConfig
    private Boolean enableQuic = false;
    @LocalConfig
    private int quicPort = 14567;
    /** QUIC 单连接最大双向 stream 数，QuicServer 启动时确定 */
    @LocalConfig
    private long quicMaxStreams = 1024;
    /** QUIC 单条双向 stream 的最大收发缓冲（字节），QuicServer 启动时确定 */
    @LocalConfig
    private long quicMaxStreamData = 1024 * 1024;

    /** TLS 证书与口令，节点级启动期配置 */
    @LocalConfig
    private TLS tls;

}
