package com.jmqtt.boot.starter.config;

import com.jmqtt.boot.starter.session.store.ClusterWebSessionCache;
import com.jmqtt.boot.starter.session.store.WebSessionCache;
import com.jmqtt.core.JmqttBroker;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AutoStart {

    @Bean
    public JmqttBroker startBroker(StarterConfig config) throws Exception {
        JmqttBroker broker = new JmqttBroker(config);
        broker.startup();
        return broker;
    }

    @Bean
    public WebSessionCache webSessionCache(StarterConfig config, JmqttBroker broker) {
        return new ClusterWebSessionCache();
    }

}
