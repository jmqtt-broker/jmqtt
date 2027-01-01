package com.jmqtt.boot.starter.bridge.driver;

import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import lombok.extern.slf4j.Slf4j;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;

/**
 * MySQL Sink 驱动：基于 {@link AbstractJdbcBridgeDriver} 的通用 JDBC 实现。
 * 仅支持 SINK 方向，由 BridgeManager 在页面与后端双重限制。
 */
@Slf4j
public class MysqlBridgeDriver extends AbstractJdbcBridgeDriver {

    @Override
    protected String displayName() {
        return "MySQL";
    }

    @Override
    protected String driverClassName() {
        return "com.mysql.cj.jdbc.Driver";
    }

    @Override
    protected String defaultPort() {
        return "3306";
    }

    @Override
    protected String buildJdbcUrl(BridgeDefinition def, String host, String port, String database) {
        boolean useSsl = "true".equalsIgnoreCase(strConfig(def, "useSSL", "false"));
        String timezone = strConfig(def, "serverTimezone", "Asia/Shanghai");
        StringBuilder url = new StringBuilder("jdbc:mysql://")
                .append(host).append(":").append(port).append("/").append(database)
                .append("?useUnicode=true&characterEncoding=utf8")
                .append("&useSSL=").append(useSsl)
                .append("&connectTimeout=5000&socketTimeout=30000");
        if (!timezone.isEmpty()) {
            url.append("&serverTimezone=").append(URLEncoder.encode(timezone, StandardCharsets.UTF_8));
        }
        if (!useSsl) {
            // MySQL 8 caching_sha2_password 在非 SSL 连接下需要允许公钥 retrieval
            url.append("&allowPublicKeyRetrieval=true");
        }
        return url.toString();
    }
}
