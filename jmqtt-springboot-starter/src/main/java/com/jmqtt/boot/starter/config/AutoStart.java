package com.jmqtt.boot.starter.config;

import com.jmqtt.core.JmqttBroker;
import com.jmqtt.core.mqtt.store.persist.DB;
import org.apache.ibatis.session.SqlSessionFactory;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;

@Configuration
@MapperScan(basePackages = "com.jmqtt.core.mqtt.store.persist.mapper", sqlSessionFactoryRef = "jmqttSqlSessionFactory")
public class AutoStart {

    @Bean
    @ConditionalOnMissingBean(JmqttBroker.class)
    @ConditionalOnBean(DataSource.class)
    public JmqttBroker startBrokerWithDataSource(StarterConfig config, DataSource dataSource) throws Exception {
        JmqttBroker broker = new JmqttBroker(config.getConfig(), dataSource);
        broker.startJmqtt();
        return broker;
    }

    @Bean
    @ConditionalOnMissingBean(value = {JmqttBroker.class, DataSource.class})
    public JmqttBroker startBroker(StarterConfig config) throws Exception {
        JmqttBroker broker = new JmqttBroker(config.getConfig());
        broker.startJmqtt();
        return broker;
    }

    @Bean("jmqttSqlSessionFactory")
    public SqlSessionFactory sqlSessionFactory(JmqttBroker broker) {
        return DB.getInstance().getSqlSessionFactory();
    }

}
