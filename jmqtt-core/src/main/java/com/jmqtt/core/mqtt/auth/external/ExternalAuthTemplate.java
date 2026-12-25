package com.jmqtt.core.mqtt.auth.external;

import cn.hutool.json.JSONException;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** 外部 HTTP 认证的请求体模板渲染与响应解析 */
public final class ExternalAuthTemplate {

    /** 请求体 / 响应体大小上限 */
    public static final int MAX_BODY_BYTES = 16 * 1024;
    public static final int MAX_MESSAGE_CHARS = 200;

    private static final Pattern PLACEHOLDER_PATTERN = Pattern.compile("\\$\\{([^{}]*)\\}");
    private static final Set<String> ALLOWED_NAMES = ExternalAuthConfig.PLACEHOLDERS.stream()
            .map(p -> p.substring(2, p.length() - 1))
            .collect(Collectors.toSet());

    private ExternalAuthTemplate() {
    }

    /**
     * 校验模板合法性（占位符白名单 + 样例渲染后必须是合法 JSON 对象 + 16KB 上限）。
     * 保存配置前调用，失败抛 IllegalArgumentException。
     */
    public static void validateTemplate(String template) {
        if (template == null || template.isBlank()) {
            throw new IllegalArgumentException("请求体模板不能为空");
        }
        if (template.getBytes(StandardCharsets.UTF_8).length > MAX_BODY_BYTES) {
            throw new IllegalArgumentException("请求体模板不能超过 16KB");
        }
        Map<String, String> vars = new HashMap<>();
        for (String name : ALLOWED_NAMES) {
            vars.put(name, "sample\"\\value");
        }
        String rendered = render(template, vars);
        if (!JSONUtil.isTypeJSONObject(rendered)) {
            throw new IllegalArgumentException("请求体模板渲染后不是合法 JSON 对象");
        }
    }

    /** 按上下文渲染 JSON 模板；仅允许白名单占位符，值在引号内做 JSON 字符串转义 */
    public static String render(String template, ExternalAuthContext ctx) {
        Map<String, String> vars = new HashMap<>();
        vars.put("clientId", nullToEmpty(ctx.getClientId()));
        vars.put("username", nullToEmpty(ctx.getUsername()));
        vars.put("password", ctx.passwordAsString());
        vars.put("remoteIp", nullToEmpty(ctx.getRemoteIp()));
        vars.put("protocolVersion", String.valueOf(ctx.getProtocolVersion()));
        vars.put("cleanStart", String.valueOf(ctx.isCleanStart()));
        vars.put("keepAlive", String.valueOf(ctx.getKeepAlive()));
        return render(template, vars);
    }

    private static String render(String template, Map<String, String> vars) {
        Matcher matcher = PLACEHOLDER_PATTERN.matcher(template);
        StringBuffer sb = new StringBuffer(template.length() + 64);
        while (matcher.find()) {
            String name = matcher.group(1);
            if (!ALLOWED_NAMES.contains(name)) {
                throw new IllegalArgumentException("不支持的占位符: ${" + name + "}");
            }
            String value = vars.getOrDefault(name, "");
            matcher.appendReplacement(sb, Matcher.quoteReplacement(escapeJson(value)));
        }
        matcher.appendTail(sb);
        String rendered = sb.toString();
        if (rendered.getBytes(StandardCharsets.UTF_8).length > MAX_BODY_BYTES) {
            throw new IllegalArgumentException("渲染后的请求体超过 16KB");
        }
        return rendered;
    }

    /** 解析外部服务响应中的 allow 布尔字段；非 JSON 对象或 allow 缺失返回 null */
    public static Boolean parseAllow(String body) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            JSONObject obj = JSONUtil.parseObj(body);
            return obj.getBool("allow", null);
        } catch (JSONException | ClassCastException e) {
            return null;
        }
    }

    /** 提取响应中的 message 字段并截断 */
    public static String parseMessage(String body) {
        if (body == null || body.isBlank()) {
            return "";
        }
        try {
            String message = JSONUtil.parseObj(body).getStr("message");
            return message == null ? "" : truncate(message, MAX_MESSAGE_CHARS);
        } catch (JSONException | ClassCastException e) {
            return "";
        }
    }

    public static String truncate(String s, int maxChars) {
        if (s == null) return "";
        return s.length() <= maxChars ? s : s.substring(0, maxChars);
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    private static String escapeJson(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '"' -> sb.append("\\\"");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }
}
