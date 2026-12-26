package com.jmqtt.boot.starter.bridge;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;

import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Source 目标 Topic 表达式解析器（白名单模板，禁用 SpEL/RCE）。
 *
 * <p>支持：
 * <ul>
 *   <li>元数据：${topic}、${clientId}、${qos}、${timestamp}、${bridgeId}</li>
 *   <li>载荷：${payload} 或 ${payload.deviceId}、${payload.data.temp}（JSON 路径）</li>
 *   <li>函数：${payload.x | default('unknown')}、${payload.ts | date('yyyy/MM/dd')}</li>
 * </ul>
 * 解析失败返回 null，由调用方回退 defaultTargetTopic 或丢弃。
 */
public final class TopicExpressionResolver {

    private static final Pattern TOKEN = Pattern.compile("\\$\\{([^}]+)\\}");
    private static final Pattern DEFAULT_FUNC = Pattern.compile("default\\(\\s*['\"]([^'\"]*)['\"]\\s*\\)");
    private static final Pattern DATE_FUNC = Pattern.compile("date\\(\\s*['\"]([A-Za-z0-9:/\\- .]+)['\"]\\s*\\)");
    private static final Pattern ARRAY_INDEX = Pattern.compile("([^\\[]+)\\[(\\d+)\\]");

    private TopicExpressionResolver() {
    }

    /**
     * @param expr       目标 topic 表达式
     * @param sourceTopic 外部消息来源 topic
     * @param clientId   注入 Broker 的 clientId（bridge:{bridgeId}）
     * @param bridgeId   桥接器 ID
     * @param qos        注入 QoS
     * @param payload    原始消息载荷
     * @return 解析后的合法 MQTT topic；失败返回 null
     */
    public static String resolve(String expr, String sourceTopic, String clientId, String bridgeId,
                                 int qos, byte[] payload) {
        if (expr == null || expr.isBlank()) {
            return null;
        }
        String payloadText = payload == null ? "" : new String(payload, StandardCharsets.UTF_8);
        JSONObject[] jsonHolder = new JSONObject[1];
        Matcher m = TOKEN.matcher(expr);
        StringBuffer sb = new StringBuffer();
        while (m.find()) {
            String token = m.group(1).trim();
            String[] parts = token.split("\\|", 2);
            String main = parts[0].trim();
            String func = parts.length > 1 ? parts[1].trim() : null;
            String value = resolveMain(main, sourceTopic, clientId, bridgeId, qos, payloadText, jsonHolder);
            if (value == null) {
                String fallback = func == null ? null : applyDefault(func);
                if (fallback == null) {
                    return null;
                }
                value = fallback;
            } else if (func != null) {
                value = applyFunc(func, value);
                if (value == null) {
                    return null;
                }
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(value));
        }
        m.appendTail(sb);
        String result = sb.toString();
        if (result.isBlank() || result.length() > 65535
                || result.contains("+") || result.contains("#") || result.indexOf('\0') >= 0) {
            return null;
        }
        return result;
    }

    private static String resolveMain(String main, String sourceTopic, String clientId, String bridgeId,
                                      int qos, String payloadText, JSONObject[] jsonHolder) {
        switch (main) {
            case "topic":
                return sourceTopic;
            case "clientId":
                return clientId;
            case "bridgeId":
                return bridgeId;
            case "qos":
                return String.valueOf(qos);
            case "timestamp":
                return String.valueOf(System.currentTimeMillis());
            case "payload":
                return payloadText;
            default:
                break;
        }
        if (!main.startsWith("payload.")) {
            return null;
        }
        String path = main.substring("payload.".length());
        if (path.isEmpty() || !path.matches("[A-Za-z0-9_.\\[\\]]+")) {
            return null;
        }
        if (jsonHolder[0] == null) {
            if (!JSONUtil.isTypeJSON(payloadText)) {
                return null;
            }
            try {
                jsonHolder[0] = JSONUtil.parseObj(payloadText);
            } catch (Exception e) {
                return null;
            }
        }
        Object cur = jsonHolder[0];
        for (String seg : path.split("\\.")) {
            if (cur == null) return null;
            Matcher idx = ARRAY_INDEX.matcher(seg);
            if (idx.matches()) {
                String key = idx.group(1);
                int i = Integer.parseInt(idx.group(2));
                if (!(cur instanceof Map<?, ?> map) || !(map.get(key) instanceof List<?> list)
                        || i >= list.size()) {
                    return null;
                }
                cur = list.get(i);
            } else if (cur instanceof Map<?, ?> map) {
                cur = map.get(seg);
            } else {
                return null;
            }
        }
        return cur == null ? null : String.valueOf(cur);
    }

    private static String applyDefault(String func) {
        Matcher m = DEFAULT_FUNC.matcher(func);
        return m.matches() ? m.group(1) : null;
    }

    private static String applyFunc(String func, String value) {
        Matcher date = DATE_FUNC.matcher(func);
        if (date.matches()) {
            try {
                long ts = parseTimestamp(value);
                SimpleDateFormat fmt = new SimpleDateFormat(date.group(1), Locale.ROOT);
                return fmt.format(new Date(ts));
            } catch (Exception e) {
                return null;
            }
        }
        return applyDefault(func) != null ? value : null;
    }

    private static long parseTimestamp(String s) {
        String trimmed = s.trim();
        if (trimmed.matches("\\d{10}")) {
            return Long.parseLong(trimmed) * 1000L;
        }
        if (trimmed.matches("\\d{13}")) {
            return Long.parseLong(trimmed);
        }
        return cn.hutool.core.date.DateUtil.parse(trimmed).getTime();
    }
}
