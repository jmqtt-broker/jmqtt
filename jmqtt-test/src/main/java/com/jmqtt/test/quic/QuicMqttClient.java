package com.jmqtt.test.quic;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.DatagramChannel;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.mqtt.*;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicChannelBootstrap;
import io.netty.handler.codec.quic.QuicClientCodecBuilder;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamType;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;

import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.net.InetSocketAddress;
import java.security.cert.X509Certificate;
import java.util.Scanner;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class QuicMqttClient {

    private final String host;
    private final int port;
    private final String clientId;
    private final EventLoopGroup group;
    private QuicChannel quicChannel;
    private QuicStreamChannel streamChannel;

    public QuicMqttClient(String host, int port, String clientId) {
        this.host = host;
        this.port = port;
        this.clientId = clientId;
        this.group = new NioEventLoopGroup(2);
    }

    public void connect() throws Exception {
        QuicSslContext sslContext = QuicSslContextBuilder.forClient()
                .trustManager((TrustManager) new InsecureTrustManager())
                .applicationProtocols("mqtt")
                .build();

        ChannelHandler quicCodec = new QuicClientCodecBuilder()
                .sslContext(sslContext)
                .maxIdleTimeout(30, TimeUnit.SECONDS)
                .initialMaxStreamsBidirectional(1024)
                .initialMaxStreamDataBidirectionalLocal(1024 * 1024)
                .initialMaxStreamDataBidirectionalRemote(1024 * 1024)
                .build();

        CountDownLatch connected = new CountDownLatch(1);
        AtomicBoolean success = new AtomicBoolean(false);

        Bootstrap bootstrap = new Bootstrap();
        bootstrap.group(group)
                .channel(NioDatagramChannel.class)
                .option(ChannelOption.SO_REUSEADDR, true)
                .handler(new ChannelInitializer<DatagramChannel>() {
                    @Override
                    protected void initChannel(DatagramChannel ch) {
                        ch.pipeline().addLast(quicCodec);
                    }
                });

        ChannelFuture bindFuture = bootstrap.bind(0).sync();
        DatagramChannel datagramChannel = (DatagramChannel) bindFuture.channel();

        InetSocketAddress remote = new InetSocketAddress(host, port);
        QuicChannelBootstrap quicBootstrap = QuicChannel.newBootstrap(datagramChannel)
                .remoteAddress(remote)
                .handler(new ChannelInboundHandlerAdapter() {
                    @Override
                    public void channelActive(ChannelHandlerContext ctx) {
                        System.out.println("QuicChannel active: " + ctx.channel());
                    }
                    @Override
                    public void channelInactive(ChannelHandlerContext ctx) {
                        System.out.println("QuicChannel inactive: " + ctx.channel());
                    }
                });

        quicBootstrap.connect().addListener((GenericFutureListener<Future<QuicChannel>>) future -> {
            if (future.isSuccess()) {
                quicChannel = future.getNow();
                success.set(true);
                connected.countDown();
            } else {
                future.cause().printStackTrace();
                connected.countDown();
            }
        });

        connected.await(10, TimeUnit.SECONDS);
        if (!success.get() || quicChannel == null) {
            throw new RuntimeException("QUIC connection failed");
        }
        System.out.println("QUIC connection established: " + quicChannel);
    }

    public void openMqttStream() throws Exception {
        CountDownLatch streamReady = new CountDownLatch(1);
        AtomicBoolean success = new AtomicBoolean(false);

        quicChannel.newStreamBootstrap()
                .type(QuicStreamType.BIDIRECTIONAL)
                .handler(new ChannelInitializer<QuicStreamChannel>() {
                    @Override
                    protected void initChannel(QuicStreamChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast("mqttEncoder", MqttEncoder.INSTANCE);
                        p.addLast("mqttDecoder", new MqttDecoder(256 * 1024));
                        p.addLast("mqttHandler", new SimpleMqttClientHandler());
                    }
                })
                .create()
                .addListener((GenericFutureListener<Future<QuicStreamChannel>>) future -> {
                    if (future.isSuccess()) {
                        streamChannel = future.getNow();
                        success.set(true);
                        streamReady.countDown();
                    } else {
                        future.cause().printStackTrace();
                        streamReady.countDown();
                    }
                });

        streamReady.await(10, TimeUnit.SECONDS);
        if (!success.get() || streamChannel == null) {
            throw new RuntimeException("Failed to open QUIC stream");
        }
        System.out.println("QUIC Stream opened: " + streamChannel);
    }

    public void mqttConnect() {
        MqttConnectMessage connect = MqttMessageBuilders.connect()
                .clientId(clientId)
                .cleanSession(true)
                .keepAlive(60)
                .protocolVersion(MqttVersion.MQTT_5)
                .build();
        streamChannel.writeAndFlush(connect);
        System.out.println("Sent MQTT CONNECT, clientId=" + clientId);
    }

    public void subscribe(String topic) {
        MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
                .messageId(1)
                .addSubscription(MqttQoS.AT_LEAST_ONCE, topic)
                .build();
        streamChannel.writeAndFlush(subscribe);
        System.out.println("Sent SUBSCRIBE topic=" + topic);
    }

    public void publish(String topic, String payload) {
        MqttPublishMessage publish = MqttMessageBuilders.publish()
                .topicName(topic)
                .retained(false)
                .qos(MqttQoS.AT_LEAST_ONCE)
                .payload(io.netty.buffer.Unpooled.wrappedBuffer(payload.getBytes()))
                .messageId(2)
                .build();
        streamChannel.writeAndFlush(publish);
        System.out.println("Sent PUBLISH topic=" + topic + " payload=" + payload);
    }

    public void disconnect() {
        if (streamChannel != null && streamChannel.isActive()) {
            streamChannel.writeAndFlush(MqttMessageBuilders.disconnect().build());
            System.out.println("Sent MQTT DISCONNECT, keeping stream open for 2s...");
            try { Thread.sleep(2000); } catch (InterruptedException ignored) {}
            streamChannel.close();
        }
        if (quicChannel != null) {
            quicChannel.close();
        }
        group.shutdownGracefully();
        System.out.println("Disconnected");
    }

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 14568;

        QuicMqttClient client = new QuicMqttClient(host, port, "quic-test-client");

        try {
            System.out.println("=== Step 1: QUIC connect ===");
            client.connect();

            System.out.println("=== Step 2: Open MQTT stream ===");
            client.openMqttStream();

            System.out.println("=== Step 3: MQTT CONNECT ===");
            client.mqttConnect();

            Thread.sleep(1000);

            System.out.println("=== Step 4: SUBSCRIBE ===");
            client.subscribe("test/quic/#");

            Thread.sleep(500);

            System.out.println("=== Step 5: PUBLISH ===");
            client.publish("test/quic/hello", "hello from QUIC MQTT client!");

            Thread.sleep(3000);

            System.out.println("=== Interactive mode ===");
            System.out.println("Commands: pub <topic> <msg> | sub <topic> | quit");
            Scanner scanner = new Scanner(System.in);
            while (scanner.hasNextLine()) {
                String line = scanner.nextLine().trim();
                if (line.isEmpty()) continue;
                if (line.equals("quit")) break;
                if (line.startsWith("pub ")) {
                    String[] parts = line.substring(4).split(" ", 2);
                    client.publish(parts[0], parts.length > 1 ? parts[1] : "");
                } else if (line.startsWith("sub ")) {
                    client.subscribe(line.substring(4));
                }
            }
        } finally {
            client.disconnect();
        }
    }

    static class SimpleMqttClientHandler extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            if (msg instanceof MqttMessage mqtt) {
                MqttMessageType type = mqtt.fixedHeader().messageType();
                switch (type) {
                    case CONNACK -> {
                        MqttConnAckMessage ack = (MqttConnAckMessage) mqtt;
                        System.out.println("<<< CONNACK: reasonCode=" + ack.variableHeader().connectReturnCode());
                    }
                    case PUBLISH -> {
                        MqttPublishMessage pub = (MqttPublishMessage) mqtt;
                        byte[] data = new byte[pub.payload().readableBytes()];
                        pub.payload().readBytes(data);
                        System.out.println("<<< PUBLISH: topic=" + pub.variableHeader().topicName()
                                + " qos=" + pub.fixedHeader().qosLevel()
                                + " payload=" + new String(data));
                        if (pub.fixedHeader().qosLevel() == MqttQoS.AT_LEAST_ONCE) {
                            MqttPubAckMessage pubAck = new MqttPubAckMessage(
                                    new MqttFixedHeader(MqttMessageType.PUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0),
                                    MqttMessageIdVariableHeader.from(pub.variableHeader().messageId())
                            );
                            ctx.writeAndFlush(pubAck);
                        }
                    }
                    case SUBACK -> {
                        MqttSubAckMessage subAck = (MqttSubAckMessage) mqtt;
                        System.out.println("<<< SUBACK: messageId=" + subAck.variableHeader().messageId()
                                + " qosLevels=" + subAck.payload().grantedQoSLevels());
                    }
                    case PUBACK -> System.out.println("<<< PUBACK: messageId=" + ((MqttPubAckMessage) mqtt).variableHeader().messageId());
                    case PINGRESP -> System.out.println("<<< PINGRESP");
                    case DISCONNECT -> System.out.println("<<< DISCONNECT");
                    default -> System.out.println("<<< " + type);
                }
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            System.out.println("<<< Channel inactive: " + ctx.channel());
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            cause.printStackTrace();
            ctx.close();
        }
    }

    static class InsecureTrustManager implements X509TrustManager {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) {}
        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) {}
        @Override
        public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
    }
}
