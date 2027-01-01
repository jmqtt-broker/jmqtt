package com.jmqtt.boot.starter.bridge.driver;

import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import lombok.extern.slf4j.Slf4j;

/**
 * PostgreSQL Sink 驱动：基于 {@link AbstractJdbcBridgeDriver} 的通用 JDBC 实现。
 * 仅支持 SINK 方向，由 BridgeManager 在页面与后端双重限制。
 */
@Slf4j
public class PostgresBridgeDriver extends AbstractJdbcBridgeDriver {

    @Override
    protected String displayName() {
        return "PostgreSQL";
    }

    @Override
    protected String driverClassName() {
        return "org.postgresql.Driver";
    }

    @Override
    protected String defaultPort() {
        return "5432";
    }

    @Override
    protected String buildJdbcUrl(BridgeDefinition def, String host, String port, String database) {
        String sslmode = strConfig(def, "sslmode", "");
        return "jdbc:postgresql://" + host + ":" + port + "/" + database
                + (sslmode.isEmpty() ? "" : "?sslmode=" + sslmode);
    }
}
