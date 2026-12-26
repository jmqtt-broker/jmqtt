package com.jmqtt.boot.starter.bridge.driver;

import com.jmqtt.boot.starter.bridge.AbstractBridgeDriver;
import com.jmqtt.boot.starter.bridge.BridgeContext;
import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.core.mqtt.bridge.PublishEvent;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.Driver;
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
 * PostgreSQL Sink 驱动：JDBC 连接池 + 参数化 INSERT（支持自定义 SQL 模板与批量字段映射）。
 * 仅支持 SINK 方向，由 BridgeManager 在页面与后端双重限制。
 */
@Slf4j
public class PostgresBridgeDriver extends AbstractBridgeDriver {

    private static final Pattern SAFE_TABLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{(topic|clientId|qos|retain|payload|timestamp)\\}");

    private final ConcurrentLinkedQueue<Connection> pool = new ConcurrentLinkedQueue<>();
    private String jdbcUrl;
    private String username;
    private String password;
    private int maxPoolSize = 8;

    @Override
    protected void doStart(BridgeDefinition def, List<BridgeRule> rules, BridgeContext ctx) {
        String host = strConfig(def, "host", "localhost");
        String port = strConfig(def, "port", "5432");
        String database = strConfig(def, "database", "");
        if (database.isEmpty()) {
            throw new IllegalStateException("PostgreSQL database is required");
        }
        String sslmode = strConfig(def, "sslmode", "");
        this.jdbcUrl = "jdbc:postgresql://" + host + ":" + port + "/" + database
                + (sslmode.isEmpty() ? "" : "?sslmode=" + sslmode);
        this.username = strConfig(def, "username", "");
        this.password = strConfig(def, "password", "");
        this.maxPoolSize = intConfig(def, "maxPoolSize", 8, 1, 64);
        try {
            Class.forName("org.postgresql.Driver");
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("PostgreSQL JDBC driver not found", e);
        }
    }

    @Override
    protected void deliver(BridgeRule rule, PublishEvent event) throws Exception {
        String sql = buildSql(rule);
        List<Object> args = buildArgs(rule, event, sql);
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

    private static String buildSql(BridgeRule rule) {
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
            throw new IllegalStateException("PostgreSQL target table invalid: " + table);
        }
        return "INSERT INTO " + table.trim()
                + " (topic, client_id, qos, retain, payload, created_at) VALUES (?, ?, ?, ?, ?, ?)";
    }

    private static List<Object> buildArgs(BridgeRule rule, PublishEvent event, String sql) {
        List<Object> args = new ArrayList<>();
        String custom = rule.getSqlTemplate();
        if (custom != null && !custom.isBlank()) {
            Matcher m = PLACEHOLDER.matcher(custom);
            while (m.find()) {
                switch (m.group(1)) {
                    case "topic" -> args.add(event.getTopic());
                    case "clientId" -> args.add(event.getClientId());
                    case "qos" -> args.add(event.getQos());
                    case "retain" -> args.add(event.isRetain());
                    case "payload" -> args.add(event.copyPayload());
                    case "timestamp" -> args.add(new Timestamp(event.getStoreTime() > 0
                            ? event.getStoreTime() : System.currentTimeMillis()));
                    default -> throw new IllegalStateException("unknown placeholder");
                }
            }
            return args;
        }
        args.add(event.getTopic());
        args.add(event.getClientId());
        args.add(event.getQos());
        args.add(event.isRetain());
        args.add(event.copyPayload());
        args.add(new Timestamp(event.getStoreTime() > 0 ? event.getStoreTime() : System.currentTimeMillis()));
        return args;
    }

    private Connection borrow() throws SQLException {
        Connection conn;
        while ((conn = pool.poll()) != null) {
            try {
                if (conn.isValid(2)) {
                    return conn;
                }
                conn.close();
            } catch (SQLException ignored) {
                // 失效连接丢弃后继续取
            }
        }
        DriverManager.setLoginTimeout(5);
        conn = DriverManager.getConnection(jdbcUrl, username, password);
        conn.setAutoCommit(true);
        return conn;
    }

    private void returnConn(Connection conn) {
        if (pool.size() >= maxPoolSize) {
            try {
                conn.close();
            } catch (SQLException ignored) {
            }
            return;
        }
        pool.offer(conn);
    }

    private void discardConn(Connection conn) {
        try {
            conn.close();
        } catch (SQLException ignored) {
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
        String host = strConfig(def, "host", "localhost");
        String port = strConfig(def, "port", "5432");
        String database = strConfig(def, "database", "");
        String sslmode = strConfig(def, "sslmode", "");
        if (database.isEmpty()) {
            throw new IllegalStateException("PostgreSQL database is required");
        }
        String url = "jdbc:postgresql://" + host + ":" + port + "/" + database
                + (sslmode.isEmpty() ? "" : "?sslmode=" + sslmode);
        DriverManager.setLoginTimeout(5);
        try (Connection conn = DriverManager.getConnection(url,
                strConfig(def, "username", ""), strConfig(def, "password", ""))) {
            if (!conn.isValid(5)) {
                throw new IllegalStateException("PostgreSQL connection is not valid");
            }
        } catch (SQLException e) {
            throw new IllegalStateException("PostgreSQL connection failed: " + e.getMessage(), e);
        }
    }
}
