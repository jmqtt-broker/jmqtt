package com.jmqtt.core.netty;

import com.jmqtt.core.common.ThreadFactoryImpl;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.control.BaseCtrl;
import com.jmqtt.core.netty.config.NettyConfig;
import com.jmqtt.core.netty.config.TLS;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.*;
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

@Slf4j
public class QuicServer {

    private final NettyConfig nettyConfig;
    private final ChannelEventExecutor nettyEventExecutor;
    private final ExecutorService executorService;
    private final EventLoopGroup quicGroup;
    private final Class<? extends DatagramChannel> datagramChannelClazz;
    private Channel serverChannel;
    private final int maxMsgSize = 256 * 1024;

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
                .streamHandler(new ChannelInitializer<QuicStreamChannel>() {
                    @Override
                    protected void initChannel(QuicStreamChannel ch) {
                        ChannelPipeline pipeline = ch.pipeline();
                        pipeline.addLast("idleStateHandler", new IdleStateHandler(60, 0, 60))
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

        try {
            ChannelFuture future = bootstrap.bind(nettyConfig.getQuicPort()).sync();
            this.serverChannel = future.channel();
            log.info("Jmqtt QUIC server started, listening port = {}", nettyConfig.getQuicPort());
        } catch (InterruptedException ex) {
            log.error("Jmqtt QUIC server start failure, port = {}", nettyConfig.getQuicPort(), ex);
            Thread.currentThread().interrupt();
        }
    }

    public void stop() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (quicGroup != null) {
            quicGroup.shutdownGracefully();
        }
    }

    class QuicMqttHandler extends ChannelInboundHandlerAdapter {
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
                        log.warn("Mqtt ctrl not found, type: {}", messageType);
                    }
                });
            } else {
                log.warn("Mqtt decode failure.");
                ctx.close();
            }
        }
    }
}
