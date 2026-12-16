package com.jmqtt.boot.starter.config;

import com.jmqtt.boot.starter.session.store.ClusterWebSessionCache;
import com.jmqtt.boot.starter.session.store.WebSessionCache;
import com.jmqtt.core.JmqttBroker;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;

@Configuration
public class AutoStart {

    @Bean
    @ConditionalOnMissingBean(JmqttBroker.class)
    public JmqttBroker startBrokerWithDataSource(StarterConfig config) throws Exception {
        JmqttBroker broker = new JmqttBroker(config);
        broker.startup();
        return broker;
    }

    @Bean
    @ConditionalOnMissingBean(value = {JmqttBroker.class, DataSource.class})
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
