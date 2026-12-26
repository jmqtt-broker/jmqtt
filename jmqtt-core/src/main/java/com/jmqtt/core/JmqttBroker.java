package com.jmqtt.core;

import cn.hutool.core.util.StrUtil;
import cn.hutool.setting.yaml.YamlUtil;
import com.jmqtt.core.cluster.JmqttCluster;
import com.jmqtt.core.common.Banner;
import com.jmqtt.core.config.ConfigSync;
import com.jmqtt.core.config.JmqttConfig;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.bridge.BrokerEventRegistry;
import com.jmqtt.core.mqtt.bridge.BrokerPublishApi;
import com.jmqtt.core.mqtt.bridge.DefaultBrokerEventRegistry;
import com.jmqtt.core.mqtt.bridge.DefaultBrokerPublishApi;
import com.jmqtt.core.mqtt.auth.DefaultJmqttAuth;
import com.jmqtt.core.mqtt.auth.JmqttAuth;
import com.jmqtt.core.mqtt.control.*;
import com.jmqtt.core.mqtt.control.dispatcher.MessageDispatcher;
import com.jmqtt.core.mqtt.metrics.MessageMetricsCollector;
import com.jmqtt.core.mqtt.store.LocalMessageStore;
import com.jmqtt.core.mqtt.store.LocalSessionStore;
import com.jmqtt.core.mqtt.store.MessageStore;
import com.jmqtt.core.mqtt.store.SessionStartupRecovery;
import com.jmqtt.core.mqtt.store.SessionStore;
import com.jmqtt.core.mqtt.subscribe.DefaultSubscriptionTreeMatcher;
import com.jmqtt.core.mqtt.subscribe.SubscriptionMatcher;
import com.jmqtt.core.mqtt.timer.TimerUtil;
import com.jmqtt.core.netty.NettyServer;
import com.jmqtt.core.netty.event.DefaultChannelEventListener;
import io.netty.handler.codec.mqtt.MqttMessageType;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.FileReader;
import java.util.Arrays;

@Slf4j
@Getter
public class JmqttBroker {

    private final JmqttConfig jmqttConfig;

    private final NettyServer nettyServer;

    private final DefaultChannelEventListener channelEventListener;

    private final MessageDispatcher messageDispatcher;

    private final SubscriptionMatcher subscriptionMatcher;

    private final JmqttAuth jmqttAuth;

    private final SessionStore sessionStore;

    private final MessageStore messageStore;

    private final BrokerEventRegistry eventRegistry;

    private final BrokerPublishApi publishApi;

    public JmqttBroker(JmqttConfig config) throws Exception {
        if (config == null) {
            config = loadConfig(null);
        }
        this.jmqttConfig = config;
        // 初始化订阅匹配器
        this.subscriptionMatcher = new DefaultSubscriptionTreeMatcher();
        // 初始化会话存储和消息存储
        this.sessionStore = new LocalSessionStore(this.subscriptionMatcher, this.jmqttConfig.getBroker().getMaxOfflineMsgNum());
        this.messageStore = new LocalMessageStore();
        // 初始化认证器
        this.jmqttAuth = new DefaultJmqttAuth(this.jmqttConfig.getBroker());
        // 初始化消息分发器
        this.messageDispatcher = new MessageDispatcher(this.sessionStore, this.messageStore, this.subscriptionMatcher);
        this.channelEventListener = new DefaultChannelEventListener(this.sessionStore, this.messageStore, this.messageDispatcher);
        this.nettyServer = new NettyServer(jmqttConfig.getNetty(), this.channelEventListener);
        // 桥接扩展点：core 只暴露纯 Java 接口，由 starter 主动注册监听器
        this.eventRegistry = new DefaultBrokerEventRegistry();
        this.publishApi = new DefaultBrokerPublishApi(this.eventRegistry);
        // 注册mqtt控制指令报文处理器
        registerCtrl();
        // 上下文工具
        JmqttContext.setBroker(this);
        JmqttContext.setBridgeApis(this.eventRegistry, this.publishApi);
    }

    public static JmqttConfig loadConfig(String configPath) throws Exception {
        JmqttConfig config = null;
        if (StrUtil.isNotBlank(configPath)) {
            config = YamlUtil.load(new FileReader(configPath), JmqttConfig.class);
        }
        if (config == null) {
            config = YamlUtil.load(JmqttConfig.class.getClassLoader().getResourceAsStream("jmqtt.yml"), JmqttConfig.class);
        }
        return config;
    }

    private void registerCtrl() {
        JmqttContext.registerCtrl(MqttMessageType.CONNECT,
                new ConnectCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                        this.jmqttConfig.getBroker().getScram(), this.sessionStore, this.messageStore,
                        this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.AUTH,
                new AuthCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                        this.jmqttConfig.getBroker().getScram(), this.sessionStore, this.messageStore,
                        this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.DISCONNECT, new DisconnectCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.PINGREQ, new PingCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.PUBLISH, new PublishCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.PUBACK, new PubAckCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.PUBREC, new PubRecCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.PUBREL, new PubRelCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.PUBCOMP, new PubCompCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.SUBSCRIBE, new SubscribeCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
        JmqttContext.registerCtrl(MqttMessageType.UNSUBSCRIBE, new UnSubscribeCtrl(this.jmqttAuth, this.jmqttConfig.getBroker(), this.jmqttConfig.getCluster(),
                this.sessionStore, this.messageStore, this.subscriptionMatcher, this.messageDispatcher));
    }

    public static void start(String... args) throws Exception {
        Banner.print(System.out);
        log.info("Jmqtt broker starting...");
        String configPath = Arrays.stream(args).filter(a -> a.startsWith("--config"))
                .findAny().map(s -> s.replace("--config=", "").trim()).orElse(null);
        JmqttBroker broker = new JmqttBroker(loadConfig(configPath));
        broker.startup();
    }

    public void startup() throws Exception {
        long start = System.currentTimeMillis();
        // 启动集群（内部会 init ClusterUserStore 等所有分布式组件）
        JmqttCluster.start(this.jmqttConfig.getCluster(), this.jmqttConfig.getBroker());
        // 启动期会话自愈：修复持久化 HOT 区残留的 ONLINE 会话与孤儿会话，必须在 Netty 监听前完成
        SessionStartupRecovery.recover(start);
        // 认证器 seed 默认用户（此时 ClusterUserStore 已 init）
        this.jmqttAuth.onClusterReady();
        // 集群统一配置
        ConfigSync.syncGlobalConfig(this.jmqttConfig);
        // 启动消息分发器
        this.messageDispatcher.start();
        // 调度任务管理
        TimerUtil.start();
        // 消息统计采集器（COLD 区累计持久化）
        MessageMetricsCollector.getInstance().start();
        // 启动网络通信
        this.nettyServer.start();
        Runtime.getRuntime().addShutdownHook(Thread.ofVirtual().unstarted(this::shutdown));
        long end = System.currentTimeMillis();
        log.info("Started JmqttBroker in {}ms", end - start);
    }

    public void shutdown() {
        this.nettyServer.stop();
        TimerUtil.stop();
        this.messageDispatcher.stop();
        // 必须在 JmqttCluster.shutdown() 之前完成最终 flush
        MessageMetricsCollector.getInstance().shutdown();
        com.jmqtt.core.mqtt.auth.external.ExternalAuthClient.getInstance().close();
        JmqttCluster.shutdown();
        log.info("Jmqtt broker shutdown!");
    }

    public static void main(String[] args) {
        try {
            start(args);
        } catch (Exception e) {
            log.error("Jmqtt start failed!", e);
        }
    }

}
