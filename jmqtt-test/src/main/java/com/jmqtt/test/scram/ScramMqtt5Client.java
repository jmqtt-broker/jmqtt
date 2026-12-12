package com.jmqtt.test.scram;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.mqtt.*;

import javax.crypto.Mac;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class ScramMqtt5Client {

    private static final String CLIENT_KEY_STR = "Client Key";
    private static final String SERVER_KEY_STR = "Server Key";
    private static final String MECHANISM = "SCRAM-SHA-256";

    private final String host;
    private final int port;
    private final String username;
    private final String password;
    private final String clientId;

    private EventLoopGroup group;
    private Channel channel;
    private final CountDownLatch connectedLatch = new CountDownLatch(1);
    private volatile boolean connected = false;
    private volatile String failureReason = null;

    public ScramMqtt5Client(String host, int port, String username, String password, String clientId) {
        this.host = host;
        this.port = port;
        this.username = username;
        this.password = password;
        this.clientId = clientId;
    }

    public void connect() throws Exception {
        group = new NioEventLoopGroup(2);
        CountDownLatch ready = new CountDownLatch(1);

        Bootstrap bootstrap = new Bootstrap();
        bootstrap.group(group)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 10000)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast("mqttEncoder", MqttEncoder.INSTANCE);
                        p.addLast("mqttDecoder", new MqttDecoder(256 * 1024));
                        p.addLast("scramHandler", new ScramAuthHandler());
                    }
                });

        ChannelFuture future = bootstrap.connect(new InetSocketAddress(host, port));
        future.addListener((ChannelFutureListener) f -> {
            if (f.isSuccess()) {
                channel = f.channel();
                ready.countDown();
            } else {
                failureReason = f.cause().getMessage();
                ready.countDown();
            }
        });

        ready.await(10, TimeUnit.SECONDS);
        if (failureReason != null) {
            throw new RuntimeException("TCP connect failed: " + failureReason);
        }
        System.out.println("[TCP] Connected to " + host + ":" + port);
    }

    public void waitForAuth() throws Exception {
        if (!connectedLatch.await(30, TimeUnit.SECONDS)) {
            throw new RuntimeException("SCRAM auth timeout");
        }
        if (!connected) {
            throw new RuntimeException("SCRAM auth failed: " + failureReason);
        }
        System.out.println("[SCRAM] Auth SUCCESS!");
    }

    public void publish(String topic, String payload) {
        MqttPublishMessage pub = MqttMessageBuilders.publish()
                .topicName(topic)
                .retained(false)
                .qos(MqttQoS.AT_LEAST_ONCE)
                .payload(io.netty.buffer.Unpooled.wrappedBuffer(payload.getBytes(StandardCharsets.UTF_8)))
                .messageId(1)
                .build();
        channel.writeAndFlush(pub);
        System.out.println("[MQTT] PUBLISH topic=" + topic + " payload=" + payload);
    }

    public void subscribe(String topic) {
        MqttSubscribeMessage sub = MqttMessageBuilders.subscribe()
                .messageId(2)
                .addSubscription(MqttQoS.AT_LEAST_ONCE, topic)
                .build();
        channel.writeAndFlush(sub);
        System.out.println("[MQTT] SUBSCRIBE topic=" + topic);
    }

    public void disconnect() {
        if (channel != null && channel.isActive()) {
            channel.writeAndFlush(MqttMessageBuilders.disconnect().build());
        }
        if (group != null) {
            group.shutdownGracefully();
        }
        System.out.println("[TCP] Disconnected");
    }

    // ===== SCRAM 实现 =====

    private static String generateNonce() {
        byte[] bytes = new byte[24];
        new SecureRandom().nextBytes(bytes);
        return Base64.getEncoder().withoutPadding().encodeToString(bytes);
    }

    private static String buildClientFirstMessage(String username, String clientNonce) {
        return "n,,n=" + username + ",r=" + clientNonce;
    }

    private static Map<String, String> parseKv(String data) {
        Map<String, String> map = new HashMap<>();
        if (data == null || data.isEmpty()) return map;
        for (String part : data.split(",")) {
            int eq = part.indexOf('=');
            if (eq > 0) map.put(part.substring(0, eq), part.substring(eq + 1));
        }
        return map;
    }

    private static byte[] pbkdf2HmacSha256(String password, byte[] salt, int iterations, int keyLenBits) throws Exception {
        PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, iterations, keyLenBits);
        SecretKeyFactory factory = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256");
        return factory.generateSecret(spec).getEncoded();
    }

    private static byte[] hmacSha256(byte[] key, byte[] data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data);
    }

    private static byte[] sha256(byte[] data) throws Exception {
        return java.security.MessageDigest.getInstance("SHA-256").digest(data);
    }

    private static byte[] xor(byte[] a, byte[] b) {
        byte[] result = new byte[a.length];
        for (int i = 0; i < a.length; i++) result[i] = (byte) (a[i] ^ b[i]);
        return result;
    }

    // ===== SCRAM Auth Handler =====

    class ScramAuthHandler extends ChannelInboundHandlerAdapter {

        private String clientNonce;
        private String combinedNonce;
        private String clientFirstMessageBare;
        private String serverFirstMessageStr;

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            // Step 1: 发 CONNECT + SCRAM client-first-message
            clientNonce = generateNonce();
            clientFirstMessageBare = "n=" + username + ",r=" + clientNonce;
            String clientFirstMessage = "n,," + clientFirstMessageBare;

            MqttProperties props = new MqttProperties();
            props.add(new MqttProperties.StringProperty(MqttProperties.AUTHENTICATION_METHOD, MECHANISM));
            props.add(new MqttProperties.BinaryProperty(MqttProperties.AUTHENTICATION_DATA,
                    clientFirstMessage.getBytes(StandardCharsets.UTF_8)));

            MqttConnectMessage connect = MqttMessageBuilders.connect()
                    .clientId(clientId)
                    .cleanSession(true)
                    .keepAlive(60)
                    .protocolVersion(MqttVersion.MQTT_5)
                    .username(null)   // ← 不传密码！
                    .password((byte[]) null)  // ← 不传密码！
                    .properties(props)
                    .build();

            ctx.writeAndFlush(connect);
            System.out.println("[SCRAM] Step 1 → CONNECT + client-first-message");
            System.out.println("         authData = " + clientFirstMessage);
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            if (msg instanceof MqttMessage mqtt) {
                MqttMessageType type = mqtt.fixedHeader().messageType();

                switch (type) {
                    case AUTH -> handleAuth((MqttMessage) mqtt, ctx);
                    case CONNACK -> handleConnAck((MqttConnAckMessage) mqtt);
                    case PUBLISH -> {
                        MqttPublishMessage pub = (MqttPublishMessage) mqtt;
                        byte[] data = new byte[pub.payload().readableBytes()];
                        pub.payload().readBytes(data);
                        System.out.println("[MQTT] <<< PUBLISH topic=" + pub.variableHeader().topicName()
                                + " payload=" + new String(data));
                    }
                    case SUBACK -> System.out.println("[MQTT] <<< SUBACK");
                    case PUBACK -> System.out.println("[MQTT] <<< PUBACK");
                    case DISCONNECT -> {
                        MqttReasonCodeAndPropertiesVariableHeader vh =
                                (MqttReasonCodeAndPropertiesVariableHeader) mqtt.variableHeader();
                        System.out.println("[MQTT] <<< DISCONNECT reasonCode=" + vh.reasonCode());
                    }
                    default -> System.out.println("[MQTT] <<< " + type);
                }
            }
        }

        private void handleAuth(MqttMessage authMsg, ChannelHandlerContext ctx) throws Exception {
            MqttReasonCodeAndPropertiesVariableHeader vh =
                    (MqttReasonCodeAndPropertiesVariableHeader) authMsg.variableHeader();
            MqttProperties props = vh.properties();
            int reasonCode = vh.reasonCode();
            byte[] authData = props != null ? getBinaryProperty(props, MqttProperties.AUTHENTICATION_DATA) : null;
            String authDataStr = authData != null ? new String(authData, StandardCharsets.UTF_8) : "";

            System.out.println("[SCRAM] <<< AUTH reasonCode=0x" + Integer.toHexString(reasonCode)
                    + " CONTINUE=" + (reasonCode == 0x18));
            System.out.println("         authData = " + authDataStr);

            if (reasonCode == 0x18) {
                // Step 2: 服务端发来 SERVER FIRST
                serverFirstMessageStr = authDataStr;
                handleServerFirst(ctx, serverFirstMessageStr);
            } else if (reasonCode == 0x00) {
                // AUTH_SUCCESS
                System.out.println("[SCRAM] Server sent AUTH_SUCCESS");
                connected = true;
                connectedLatch.countDown();
                ctx.pipeline().remove(this);
            }
        }

        private void handleServerFirst(ChannelHandlerContext ctx, String serverFirstMessage) throws Exception {
            Map<String, String> svr = parseKv(serverFirstMessage);
            combinedNonce = svr.get("r");
            String saltB64 = svr.get("s");
            String iterStr = svr.get("i");

            if (combinedNonce == null || saltB64 == null || iterStr == null) {
                throw new RuntimeException("Invalid server-first-message: " + serverFirstMessage);
            }

            // 校验 nonce 前缀
            if (!combinedNonce.startsWith(clientNonce)) {
                throw new RuntimeException("Server nonce mismatch: expected prefix " + clientNonce);
            }

            byte[] salt = Base64.getDecoder().decode(saltB64);
            int iterations = Integer.parseInt(iterStr);

            byte[] saltedPassword = pbkdf2HmacSha256(password, salt, iterations, 256);
            byte[] clientKey = hmacSha256(saltedPassword, CLIENT_KEY_STR.getBytes(StandardCharsets.US_ASCII));
            byte[] storedKey = sha256(clientKey);
            byte[] serverKey = hmacSha256(saltedPassword, SERVER_KEY_STR.getBytes(StandardCharsets.US_ASCII));

            String channelBinding = "c=" + Base64.getEncoder().encodeToString("n,".getBytes(StandardCharsets.UTF_8));
            String clientProofWithoutP = channelBinding + ",r=" + combinedNonce;
            String authMessage = clientFirstMessageBare + "," + serverFirstMessage + "," + clientProofWithoutP;
            byte[] clientSig = hmacSha256(storedKey, authMessage.getBytes(StandardCharsets.UTF_8));
            byte[] clientProof = xor(clientKey, clientSig);

            byte[] serverSig = hmacSha256(serverKey, authMessage.getBytes(StandardCharsets.UTF_8));
            System.out.println("[SCRAM] Client computed: saltedPassword.len=" + saltedPassword.length
                    + " clientKey.len=" + clientKey.length
                    + " storedKey.len=" + storedKey.length
                    + " serverKey.len=" + serverKey.length);

            String clientProofStr = clientProofWithoutP + ",p=" + Base64.getEncoder().encodeToString(clientProof);

            MqttProperties props = new MqttProperties();
            props.add(new MqttProperties.StringProperty(MqttProperties.AUTHENTICATION_METHOD, MECHANISM));
            props.add(new MqttProperties.BinaryProperty(MqttProperties.AUTHENTICATION_DATA,
                    clientProofStr.getBytes(StandardCharsets.UTF_8)));

            MqttMessage authMsg = new MqttMessage(
                    new MqttFixedHeader(MqttMessageType.AUTH, false, MqttQoS.AT_MOST_ONCE, false, 0),
                    new MqttReasonCodeAndPropertiesVariableHeader((byte) 0x18, props)
            );

            ctx.writeAndFlush(authMsg);
            System.out.println("[SCRAM] Step 3 → AUTH + client-proof");
            System.out.println("         authData = " + clientProofStr);
        }

        private void handleConnAck(MqttConnAckMessage ack) {
            MqttConnectReturnCode code = ack.variableHeader().connectReturnCode();
            if (code == MqttConnectReturnCode.CONNECTION_ACCEPTED) {
                System.out.println("[MQTT] <<< CONNACK: CONNECTION ACCEPTED");
                connected = true;
                connectedLatch.countDown();
                channel.pipeline().remove(this);
            } else {
                failureReason = "CONNACK: " + code;
                connectedLatch.countDown();
            }
        }

        private byte[] getBinaryProperty(MqttProperties props, int id) {
            MqttProperties.BinaryProperty prop = (MqttProperties.BinaryProperty) props.getProperty(id);
            return prop != null ? prop.value() : null;
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            cause.printStackTrace();
            failureReason = cause.getMessage();
            connectedLatch.countDown();
            ctx.close();
        }
    }

    // ===== main =====

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 1883;
        String username = args.length > 2 ? args[2] : "jmqtt";
        String password = args.length > 3 ? args[3] : "jmqtt";

        ScramMqtt5Client client = new ScramMqtt5Client(host, port, username, password,
                "scram-test-" + UUID.randomUUID().toString().substring(0, 8));

        try {
            client.connect();
            client.waitForAuth();

            Thread.sleep(500);

            client.subscribe("test/#");
            Thread.sleep(500);

            client.publish("test/hello", "hello from SCRAM client!");
            Thread.sleep(3000);

            System.out.println("\n=== Interactive mode ===");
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
}
