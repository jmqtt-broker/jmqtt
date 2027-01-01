package com.jmqtt.boot.starter.bridge.driver;

import com.jmqtt.boot.starter.bridge.AbstractBridgeDriver;
import com.jmqtt.boot.starter.bridge.BridgeContext;
import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.core.mqtt.bridge.PublishEvent;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * JDBC Sink 驱动公共骨架：轻量连接池 + 参数化 INSERT（支持自定义 SQL 模板与批量字段映射）。
 * 仅支持 SINK 方向，由 BridgeManager 在页面与后端双重限制。
 *
 * <p>子类只需提供驱动类名、默认端口与 JDBC URL 构造逻辑；SQL 模板占位符体系为
 * {@code ${topic} ${clientId} ${qos} ${retain} ${payload} ${timestamp}}，全部参数化绑定。
 */
@Slf4j
public abstract class AbstractJdbcBridgeDriver extends AbstractBridgeDriver {

    protected static final Pattern SAFE_TABLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");
    protected static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{(topic|clientId|qos|retain|payload|timestamp)\\}");

    private final ConcurrentLinkedQueue<Connection> pool = new ConcurrentLinkedQueue<>();
    private String jdbcUrl;
    private String username;
    private String password;
    private int maxPoolSize = 8;

    protected abstract String displayName();

    protected abstract String driverClassName();

    protected abstract String defaultPort();

    protected abstract String buildJdbcUrl(BridgeDefinition def, String host, String port, String database);

    protected void initialize(BridgeDefinition def) {
        String host = strConfig(def, "host", "localhost");
        String port = strConfig(def, "port", defaultPort());
        String database = strConfig(def, "database", "");
        if (database.isEmpty()) {
            throw new IllegalStateException(displayName() + " database is required");
        }
        this.jdbcUrl = buildJdbcUrl(def, host, port, database);
        this.username = strConfig(def, "username", "");
        this.password = strConfig(def, "password", "");
        this.maxPoolSize = intConfig(def, "maxPoolSize", 8, 1, 64);
        try {
            Class.forName(driverClassName());
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(displayName() + " JDBC driver not found", e);
        }
    }

    @Override
    protected void doStart(BridgeDefinition def, List<BridgeRule> rules, BridgeContext ctx) {
        initialize(def);
    }

    @Override
    protected void deliver(BridgeRule rule, PublishEvent event) throws Exception {
        String sql = buildSql(rule);
        List<Object> args = buildArgs(rule, event);
        Connection conn = borrow();
        try {
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                for (int i = 0; i < args.size(); i++) {
                    ps.setObject(i + 1, args.get(i));
                }
                ps.executeUpdate();
            }
            if (!conn.getAutoCommit()) {
                conn.commit();
            }
            returnConn(conn);
        } catch (Exception e) {
            discardConn(conn);
            throw e;
        }
    }

    protected static String buildSql(BridgeRule rule) {
        String custom = rule.getSqlTemplate();
        if (custom != null && !custom.isBlank()) {
            Matcher m = PLACEHOLDER.matcher(custom);
            StringBuffer sb = new StringBuffer();
            while (m.find()) {
                m.appendReplacement(sb, "?");
            }
            m.appendTail(sb);
            return sb.toString();
        }
        String table = rule.getTargetTopic();
        if (table == null || !SAFE_TABLE.matcher(table.trim()).matches()) {
            throw new IllegalStateException("target table invalid: " + table);
        }
        return "INSERT INTO " + table.trim()
                + " (topic, client_id, qos, retain, payload, created_at) VALUES (?, ?, ?, ?, ?, ?)";
    }

    protected static List<Object> buildArgs(BridgeRule rule, PublishEvent event) {
        List<Object> args = new ArrayList<>();
        String custom = rule.getSqlTemplate();
        if (custom != null && !custom.isBlank()) {
            Matcher m = PLACEHOLDER.matcher(custom);
            while (m.find()) {
                args.add(resolveArg(m.group(1), event));
            }
            return args;
        }
        args.add(event.getTopic());
        args.add(event.getClientId());
        args.add(event.getQos());
        args.add(event.isRetain());
        args.add(event.copyPayload());
        args.add(timestampOf(event));
        return args;
    }

    private static Object resolveArg(String key, PublishEvent event) {
        return switch (key) {
            case "topic" -> event.getTopic();
            case "clientId" -> event.getClientId();
            case "qos" -> event.getQos();
            case "retain" -> event.isRetain();
            case "payload" -> event.copyPayload();
            case "timestamp" -> timestampOf(event);
            default -> throw new IllegalStateException("unknown placeholder: " + key);
        };
    }

    private static Timestamp timestampOf(PublishEvent event) {
        return new Timestamp(event.getStoreTime() > 0 ? event.getStoreTime() : System.currentTimeMillis());
    }

    private Connection borrow() throws SQLException {
        Connection conn;
        while ((conn = pool.poll()) != null) {
            try {
                if (conn.isValid(2)) {
                    return conn;
                }
                conn.close();
            } catch (SQLException e) {
                log.debug("[Bridge-JDBC] discard invalid connection: {}", e.getMessage());
            }
        }
        DriverManager.setLoginTimeout(5);
        conn = DriverManager.getConnection(jdbcUrl, username, password);
        conn.setAutoCommit(true);
        return conn;
    }

    private void returnConn(Connection conn) {
        if (pool.size() >= maxPoolSize) {
            discardConn(conn);
            return;
        }
        pool.offer(conn);
    }

    private void discardConn(Connection conn) {
        try {
            conn.close();
        } catch (SQLException e) {
            log.debug("[Bridge-JDBC] close connection failed: {}", e.getMessage());
        }
    }

    @Override
    protected void doStop() {
        Connection conn;
        while ((conn = pool.poll()) != null) {
            discardConn(conn);
        }
    }

    @Override
    public void test(BridgeDefinition def, List<BridgeRule> rules) {
        initialize(def);
        DriverManager.setLoginTimeout(5);
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password)) {
            if (!conn.isValid(5)) {
                throw new IllegalStateException(displayName() + " connection is not valid");
            }
        } catch (SQLException e) {
            throw new IllegalStateException(displayName() + " connection failed: " + e.getMessage(), e);
        }
    }
}
