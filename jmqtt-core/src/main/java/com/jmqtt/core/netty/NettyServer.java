package com.jmqtt.core.netty;

import com.jmqtt.core.common.Control;
import com.jmqtt.core.common.JmqttConst;
import com.jmqtt.core.common.ThreadFactoryImpl;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.control.BaseCtrl;
import com.jmqtt.core.netty.coder.WebSocketDecoder;
import com.jmqtt.core.netty.coder.WebSocketEncoder;
import com.jmqtt.core.netty.config.NettyConfig;
import com.jmqtt.core.netty.config.TLS;
import com.jmqtt.core.netty.event.ChannelEventListener;
import com.jmqtt.core.netty.helper.ChannelUtil;
import com.jmqtt.core.netty.session.ClientManager;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.*;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.kqueue.KQueueEventLoopGroup;
import io.netty.channel.kqueue.KQueueServerSocketChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpContentCompressor;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.timeout.IdleStateHandler;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

@Slf4j
public class NettyServer implements Control {

    private final NettyConfig nettyConfig;
    private int maxMsgSize = 256 * 1024;
    private final EventLoopGroup selectorGroup;
    private final EventLoopGroup ioGroup;
    private final Class<? extends ServerChannel> clazz;
    private final ChannelEventExecutor nettyEventExecutor;
    private final ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor();
    private volatile QuicServer quicServer;

    public NettyServer(NettyConfig nettyConfig, ChannelEventListener listener) {
        TLS tls = nettyConfig.getTls();
        if (tls != null) {
            tls.checkTlsConfig();
        } else {
            nettyConfig.setTls(TLS.defaultConfig());
        }
        this.nettyConfig = nettyConfig;
        this.nettyEventExecutor = new ChannelEventExecutor(listener);
        int coreThreadNum = Runtime.getRuntime().availableProcessors();
        String osName = System.getProperty("os.name").toLowerCase();
        if (osName.contains("linux") && nettyConfig.getUseEpoll()) {
            selectorGroup = new EpollEventLoopGroup(coreThreadNum,
                    new ThreadFactoryImpl("SelectorEventGroup"));
            ioGroup = new EpollEventLoopGroup(coreThreadNum * 2,
                    new ThreadFactoryImpl("IOEventGroup"));
            clazz = EpollServerSocketChannel.class;
        } else if (osName.contains("mac")) {
            selectorGroup = new KQueueEventLoopGroup(coreThreadNum,
                    new ThreadFactoryImpl("SelectorEventGroup"));
            ioGroup = new KQueueEventLoopGroup(coreThreadNum * 2,
                    new ThreadFactoryImpl("IOEventGroup"));
            clazz = KQueueServerSocketChannel.class;
        } else {
            selectorGroup = new NioEventLoopGroup(coreThreadNum,
                    new ThreadFactoryImpl("SelectorEventGroup"));
            ioGroup = new NioEventLoopGroup(coreThreadNum * 2,
                    new ThreadFactoryImpl("IOEventGroup"));
            clazz = NioServerSocketChannel.class;
        }
    }

    @Override
    public void start() {
        this.nettyEventExecutor.start();
        if (nettyConfig.getEnableTcp()) {
            startTcpServer(false, nettyConfig.getTcpPort());
        }

        if (nettyConfig.getEnableSslTcp()) {
            startTcpServer(true, nettyConfig.getSslTcpPort());
        }

        if (nettyConfig.getEnableWebsocket()) {
            startWebsocketServer(false, nettyConfig.getWebsocketPort());
        }

        if (nettyConfig.getEnableSslWebsocket()) {
            startWebsocketServer(true, nettyConfig.getSslWebsocketPort());
        }

        // QUIC 按需创建：构造函数会分配 EventLoopGroup，未启用时不创建，避免空耗线程资源。
        // 复用 NettyServer 的 nettyEventExecutor 与 executorService，QUIC 不单独建线程池。
        if (Boolean.TRUE.equals(nettyConfig.getEnableQuic())) {
            quicServer = new QuicServer(nettyConfig, nettyEventExecutor, executorService);
            quicServer.start();
        }
    }

    private void startWebsocketServer(boolean useSsl, Integer port) {
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(selectorGroup, ioGroup)
                .channel(clazz)
                .option(ChannelOption.SO_BACKLOG, nettyConfig.getTcpBackLog())
                .childOption(ChannelOption.TCP_NODELAY, nettyConfig.getNoDelay())
                .childOption(ChannelOption.SO_SNDBUF, nettyConfig.getTcpSndBuf())
                .option(ChannelOption.SO_RCVBUF, nettyConfig.getTcpRcvBuf())
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.SO_KEEPALIVE, nettyConfig.getSoKeepAlive())
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socketChannel) {
                        applyDynamicChannelOptions(socketChannel);
                        ChannelPipeline pipeline = socketChannel.pipeline();
                        if (useSsl) {
                            pipeline.addLast("ssl", nettyConfig.getTls().getSslHandler(socketChannel));
                        }
                        pipeline.addLast("idleStateHandler", new IdleStateHandler(0, 0, 0))
                                .addLast("httpCodec", new HttpServerCodec())
                                .addLast("aggregator", new HttpObjectAggregator(65535))
                                .addLast("compressor", new HttpContentCompressor())
                                .addLast("webSocketHandler", new WebSocketServerProtocolHandler("/mqtt", JmqttConst.MQTT_VERSION_SUPPORT, false, 65536))
                                .addLast("webSocketDecoder", new WebSocketDecoder())
                                .addLast("webSocketEncoder", new WebSocketEncoder())
                                .addLast("mqttDecoder", new MqttDecoder(maxMsgSize))
                                .addLast("mqttEncoder", MqttEncoder.INSTANCE)
                                .addLast("nettyConnectionManager", new NettyConnectHandler(nettyEventExecutor))
                                .addLast("mqttHandler", new MqttHandler());
                    }
                });
        if (nettyConfig.getPooledByteBufAllocatorEnable()) {
            bootstrap.childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT);
        }
        try {
            ChannelFuture future = bootstrap.bind(port).sync();
            log.info("Jmqtt webSocket server started, ssl = {}, listening port = {}", useSsl, port);
        } catch (InterruptedException ex) {
            log.info("Jmqtt webSocket server started failure, ssl = {}", useSsl, ex);
        }
    }

    private void startTcpServer(boolean useSsl, Integer port) {
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(selectorGroup, ioGroup)
                .channel(clazz)
                .option(ChannelOption.SO_BACKLOG, nettyConfig.getTcpBackLog())
                .childOption(ChannelOption.TCP_NODELAY, nettyConfig.getNoDelay())
                .childOption(ChannelOption.SO_SNDBUF, nettyConfig.getTcpSndBuf())
                .option(ChannelOption.SO_RCVBUF, nettyConfig.getTcpRcvBuf())
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.SO_KEEPALIVE, nettyConfig.getSoKeepAlive())
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socketChannel) {
                        applyDynamicChannelOptions(socketChannel);
                        ChannelPipeline pipeline = socketChannel.pipeline();
                        if (useSsl) {
                            pipeline.addLast("ssl", nettyConfig.getTls().getSslHandler(socketChannel));
                        }
                        pipeline.addLast("idleStateHandler", new IdleStateHandler(60, 0, 60))
                                .addLast("mqttEncoder", MqttEncoder.INSTANCE)
                                .addLast("mqttDecoder", new MqttDecoder(maxMsgSize))
                                .addLast("nettyConnectionManager", new NettyConnectHandler(
                                        nettyEventExecutor))
                                .addLast("mqttHandler", new MqttHandler());
                    }
                });
        if (nettyConfig.getPooledByteBufAllocatorEnable()) {
            bootstrap.childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT);
        }
        try {
            bootstrap.bind(port).sync();
            log.info("Jmqtt tcp server started, ssl = {}, listening port = {}", useSsl, port);
        } catch (InterruptedException ex) {
            log.info("Jmqtt tcp server start failure, ssl = {}", useSsl, ex);
        }
    }


    /**
     * 动态读取 NettyConfig，把 TCP socket 选项应用到新接入连接。
     * 控制台修改后的值由 ConfigSync 更新到同一个 NettyConfig 实例，无需重启即可对新连接生效。
     */
    private void applyDynamicChannelOptions(SocketChannel channel) {
        try {
            ChannelConfig cfg = channel.config();
            cfg.setOption(ChannelOption.TCP_NODELAY, nettyConfig.getNoDelay());
            cfg.setOption(ChannelOption.SO_KEEPALIVE, nettyConfig.getSoKeepAlive());
            cfg.setOption(ChannelOption.SO_SNDBUF, nettyConfig.getTcpSndBuf());
            cfg.setOption(ChannelOption.SO_RCVBUF, nettyConfig.getTcpRcvBuf());
            cfg.setOption(ChannelOption.ALLOCATOR,
                    Boolean.TRUE.equals(nettyConfig.getPooledByteBufAllocatorEnable())
                            ? PooledByteBufAllocator.DEFAULT : UnpooledByteBufAllocator.DEFAULT);
        } catch (Exception e) {
            log.warn("Apply dynamic netty channel options failed, remote={}", channel.remoteAddress(), e);
        }
    }

    @Override
    public void stop() {
        if (quicServer != null) {
            quicServer.stop();
        }
        // 主动关闭所有活跃连接并等待 channelInactive -> offlineSession 落盘，
        // 避免 nettyEventExecutor 被提前 interrupt 导致 ONLINE 状态残留到持久化区。
        List<ChannelFuture> closeFutures = new ArrayList<>();
        ClientManager.forEach(session -> {
            ChannelHandlerContext ctx = session.getCtx();
            if (ctx != null && ctx.channel().isActive()) {
                closeFutures.add(ctx.channel().close());
            }
        });
        for (ChannelFuture f : closeFutures) {
            try {
                f.await(500, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(3_000);
        while ((!ClientManager.isEmpty() || !nettyEventExecutor.isEmpty())
                && System.nanoTime() < deadline) {
            LockSupport.parkNanos(1_000_000L);
        }
        if (selectorGroup != null) {
            selectorGroup.shutdownGracefully();
        }
        if (ioGroup != null) {
            ioGroup.shutdownGracefully();
        }
        nettyEventExecutor.stop();
    }

    class MqttHandler extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object obj) {
            MqttMessage mqttMessage = (MqttMessage) obj;
            if (mqttMessage != null && mqttMessage.decoderResult().isSuccess()) {
                MqttMessageType messageType = mqttMessage.fixedHeader().messageType();
                executorService.submit(() -> {
                    BaseCtrl ctrl = JmqttContext.getCtrl(messageType);
                    if (ctrl != null) {
                        ctrl.processCtrl(ctx, mqttMessage);
                    } else {
                        log.warn("Mqtt ctrl not found,  type: {}", messageType);
                    }
                });
            } else {
                log.warn("Mqtt decode failure.");
                ctx.close();
            }
        }
    }
}
