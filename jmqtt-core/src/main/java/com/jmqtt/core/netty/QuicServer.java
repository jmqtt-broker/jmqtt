package com.jmqtt.core.netty;

import com.jmqtt.core.common.ThreadFactoryImpl;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.control.BaseCtrl;
import com.jmqtt.core.netty.config.NettyConfig;
import com.jmqtt.core.netty.config.TLS;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.EpollDatagramChannel;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.kqueue.KQueueDatagramChannel;
import io.netty.channel.kqueue.KQueueEventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.DatagramChannel;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.quic.QuicServerCodecBuilder;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.timeout.IdleStateHandler;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * MQTT over QUIC 服务端。
 *
 * <p>由 NettyServer 按 {@link NettyConfig#getEnableQuic()} 开关启停，共享其
 * ChannelEventExecutor 与业务 ExecutorService，不单独创建线程池。
 *
 * <p>QUIC 依赖 netty-tcnative 的 native 库（BoringSSL）。native 不可用时
 * {@code new QuicServerCodecBuilder()} 会在构造阶段抛 {@link Throwable}，
 * 因此整个启动流程必须包在 try-catch 内降级，避免冲垮 broker 主启动链路。
 */
@Slf4j
public class QuicServer {

    private final NettyConfig nettyConfig;
    private final ChannelEventExecutor nettyEventExecutor;
    private final ExecutorService executorService;
    private final EventLoopGroup quicGroup;
    private final Class<? extends DatagramChannel> datagramChannelClazz;
    private final int maxMsgSize = 256 * 1024;

    private volatile Channel serverChannel;
    private volatile boolean started = false;

    public QuicServer(NettyConfig nettyConfig, ChannelEventExecutor eventExecutor, ExecutorService executorService) {
        this.nettyConfig = nettyConfig;
        this.nettyEventExecutor = eventExecutor;
        this.executorService = executorService;
        int coreThreadNum = Runtime.getRuntime().availableProcessors();
        String osName = System.getProperty("os.name").toLowerCase();
        if (osName.contains("linux") && nettyConfig.getUseEpoll()) {
            quicGroup = new EpollEventLoopGroup(coreThreadNum * 2, new ThreadFactoryImpl("QUIC-EventGroup"));
            datagramChannelClazz = EpollDatagramChannel.class;
        } else if (osName.contains("mac")) {
            quicGroup = new KQueueEventLoopGroup(coreThreadNum * 2, new ThreadFactoryImpl("QUIC-EventGroup"));
            datagramChannelClazz = KQueueDatagramChannel.class;
        } else {
            quicGroup = new NioEventLoopGroup(coreThreadNum * 2, new ThreadFactoryImpl("QUIC-EventGroup"));
            datagramChannelClazz = NioDatagramChannel.class;
        }
    }

    public void start() {
        if (started) {
            return;
        }
        try {
            TLS tls = nettyConfig.getTls();
            if (tls == null) {
                tls = TLS.defaultConfig();
                nettyConfig.setTls(tls);
            }
            tls.checkTlsConfig();

            QuicSslContext quicSslContext = tls.createQuicSslContext();
            if (quicSslContext == null) {
                log.error("Failed to create QUIC SSL context, QUIC server not started.");
                return;
            }

            QuicServerCodecBuilder codecBuilder = new QuicServerCodecBuilder()
                    .sslContext(quicSslContext)
                    .maxIdleTimeout(30, TimeUnit.SECONDS)
                    .initialMaxStreamsBidirectional(nettyConfig.getQuicMaxStreams())
                    .initialMaxStreamDataBidirectionalLocal(nettyConfig.getQuicMaxStreamData())
                    .initialMaxStreamDataBidirectionalRemote(nettyConfig.getQuicMaxStreamData())
                    .streamHandler(new ChannelInitializer<QuicStreamChannel>() {
                        @Override
                        protected void initChannel(QuicStreamChannel ch) {
                            ch.pipeline()
                                    .addLast("idleStateHandler", new IdleStateHandler(60, 0, 60))
                                    .addLast("mqttEncoder", MqttEncoder.INSTANCE)
                                    .addLast("mqttDecoder", new MqttDecoder(maxMsgSize))
                                    .addLast("nettyConnectionManager", new NettyConnectHandler(nettyEventExecutor))
                                    .addLast("mqttHandler", new QuicMqttHandler());
                        }
                    });

            ChannelHandler quicCodec = codecBuilder.build();

            Bootstrap bootstrap = new Bootstrap();
            bootstrap.group(quicGroup)
                    .channel(datagramChannelClazz)
                    .option(ChannelOption.SO_REUSEADDR, true)
                    .option(ChannelOption.SO_RCVBUF, nettyConfig.getTcpRcvBuf())
                    .option(ChannelOption.SO_SNDBUF, nettyConfig.getTcpSndBuf())
                    .handler(new ChannelInitializer<DatagramChannel>() {
                        @Override
                        protected void initChannel(DatagramChannel ch) {
                            ch.pipeline().addLast(quicCodec);
                        }
                    });

            if (nettyConfig.getPooledByteBufAllocatorEnable()) {
                bootstrap.option(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT);
            }

            ChannelFuture future = bootstrap.bind(nettyConfig.getQuicPort()).sync();
            this.serverChannel = future.channel();
            this.started = true;
            log.info("Jmqtt QUIC server started, listening port = {}", nettyConfig.getQuicPort());
        } catch (Throwable t) {
            // native 库缺失 / 端口占用 / SSL 配置错误都在此降级，不影响 TCP/WS 其他端口
            log.error("Jmqtt QUIC server start failure, port = {}, QUIC disabled.", nettyConfig.getQuicPort(), t);
            cleanup();
        }
    }

    public void stop() {
        if (!started) {
            return;
        }
        try {
            if (serverChannel != null) {
                serverChannel.close().sync();
            }
        } catch (InterruptedException e) {
            log.warn("QUIC server channel close interrupted.", e);
            Thread.currentThread().interrupt();
        } finally {
            cleanup();
            log.info("Jmqtt QUIC server stopped.");
        }
    }

    private void cleanup() {
        this.started = false;
        this.serverChannel = null;
        if (quicGroup != null && !quicGroup.isShuttingDown()) {
            quicGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS);
        }
    }

    class QuicMqttHandler extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object obj) {
            if (!(obj instanceof MqttMessage mqttMessage)) {
                log.warn("QUIC received non-MQTT message: {}", obj);
                return;
            }
            if (mqttMessage.decoderResult().isSuccess()) {
                MqttMessageType messageType = mqttMessage.fixedHeader().messageType();
                executorService.submit(() -> {
                    BaseCtrl ctrl = JmqttContext.getCtrl(messageType);
                    if (ctrl != null) {
                        ctrl.processCtrl(ctx, mqttMessage);
                    } else {
                        log.warn("Mqtt ctrl not found, type: {}", messageType);
                    }
                });
            } else {
                log.warn("Mqtt decode failure on QUIC stream.");
                ctx.close();
            }
        }
    }
}
