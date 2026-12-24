package com.jmqtt.core.mqtt.helper;

import com.jmqtt.core.common.JmqttConst;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * MQTT 主题过滤器工具：共享订阅前缀剥离、合法性校验、发布匹配、订阅范围子集判定，
 * 以及 ACL 规则主题中的 ${clientId} / ${username} 占位符展开。
 */
public final class TopicFilterUtil {

    public static final String PLACEHOLDER_CLIENT_ID = "${clientId}";
    public static final String PLACEHOLDER_USERNAME = "${username}";
    private static final Pattern PLACEHOLDER_PATTERN = Pattern.compile("\\$\\{([^}]*)\\}");

    private TopicFilterUtil() {
    }

    /** 校验规则主题中仅使用受支持的占位符；返回 null 表示合法 */
    public static String validatePlaceholders(String filter) {
        if (filter == null || !filter.contains("${")) {
            return null;
        }
        Matcher m = PLACEHOLDER_PATTERN.matcher(filter);
        while (m.find()) {
            String name = m.group(1);
            if (!"clientId".equals(name) && !"username".equals(name)) {
                return "不支持的占位符 ${" + name + "}，仅支持 ${clientId} 和 ${username}";
            }
        }
        return null;
    }

    /**
     * 展开 ACL 规则主题中的 ${clientId} / ${username} 占位符。
     * 含占位符但身份缺失（null/空）、身份值含通配符（防止越权放大）或出现未知占位符时，
     * 返回 null，调用方应视为该规则不命中。
     */
    public static String resolvePlaceholders(String filter, String clientId, String username) {
        if (filter == null) {
            return null;
        }
        if (!filter.contains("${")) {
            return filter;
        }
        Matcher m = PLACEHOLDER_PATTERN.matcher(filter);
        StringBuffer sb = new StringBuffer();
        while (m.find()) {
            String name = m.group(1);
            String value;
            if ("clientId".equals(name)) {
                value = clientId;
            } else if ("username".equals(name)) {
                value = username;
            } else {
                return null;
            }
            if (value == null || value.isEmpty()
                    || value.contains(JmqttConst.WILDCARD_SINGLE)
                    || value.contains(JmqttConst.WILDCARD_MULTY)) {
                return null;
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(value));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    /** 统计订阅主题的层级数（按 / 分隔，保留空层级；共享订阅先剥离 $share/{group}/ 前缀） */
    public static int topicLevelCount(String filter) {
        String real = stripShare(filter);
        if (real == null || real.isEmpty()) {
            return 0;
        }
        return real.split("/", -1).length;
    }

    /** 剥离 $share/{group}/ 前缀，返回真实 topicFilter */
    public static String stripShare(String filter) {
        if (filter == null) {
            return null;
        }
        String prefix = JmqttConst.SHARE_IDENTIFIERS + "/";
        if (filter.startsWith(prefix)) {
            int secondSlash = filter.indexOf('/', prefix.length());
            if (secondSlash < 0) {
                return null;
            }
            String rest = filter.substring(secondSlash + 1);
            return rest.isEmpty() ? null : rest;
        }
        return filter;
    }

    /** 校验规则中的 topicFilter 是否合法（规则一律写真实主题，不接受 $share/ 前缀） */
    public static boolean isValidFilter(String filter) {
        if (filter == null || filter.isEmpty() || filter.length() > 256 || filter.startsWith(JmqttConst.SHARE_IDENTIFIERS)) {
            return false;
        }
        String[] tokens = filter.split("/", -1);
        for (int i = 0; i < tokens.length; i++) {
            String t = tokens[i];
            if (t.contains(JmqttConst.WILDCARD_MULTY)) {
                if (!t.equals(JmqttConst.WILDCARD_MULTY) || i != tokens.length - 1) {
                    return false;
                }
            } else if (t.contains(JmqttConst.WILDCARD_SINGLE) && !t.equals(JmqttConst.WILDCARD_SINGLE)) {
                return false;
            }
        }
        return true;
    }

    /** 判断实际发布 topic 是否匹配规则 filter（MQTT 语义：# 匹配零层或多层，但不匹配 $ 开头的系统主题） */
    public static boolean isMatch(String pubTopic, String filter) {
        String f = stripShare(filter);
        if (pubTopic == null || f == null || !isValidFilter(f)) {
            return false;
        }
        if (pubTopic.startsWith("$") && f.startsWith("#")) {
            return false;
        }
        if (pubTopic.equals(f)) {
            return true;
        }
        String[] p = pubTopic.split("/", -1);
        String[] s = f.split("/", -1);
        for (int i = 0; i < s.length; i++) {
            if (JmqttConst.WILDCARD_MULTY.equals(s[i])) {
                return i == s.length - 1;
            }
            if (i >= p.length) {
                return false;
            }
            if (!JmqttConst.WILDCARD_SINGLE.equals(s[i]) && !s[i].equals(p[i])) {
                return false;
            }
        }
        return p.length == s.length;
    }

    /**
     * 判断 requestedFilter 覆盖的所有主题是否都被 grantFilter 覆盖（SUBSCRIBE 准入用）。
     * 防止授权 sensor/+ 却订阅 sensor/# 造成越权；允许 grant=sensor/# 覆盖 requested=sensor/+ 或 sensor。
     */
    public static boolean isSubset(String grantFilter, String requestedFilter) {
        String g0 = stripShare(grantFilter);
        String r0 = stripShare(requestedFilter);
        if (g0 == null || r0 == null || !isValidFilter(g0) || !isValidFilter(r0)) {
            return false;
        }
        String[] g = g0.split("/", -1);
        String[] r = r0.split("/", -1);
        for (int i = 0; i < g.length; i++) {
            if (JmqttConst.WILDCARD_MULTY.equals(g[i])) {
                return i == g.length - 1;
            }
            if (i >= r.length) {
                return false;
            }
            if (JmqttConst.WILDCARD_MULTY.equals(r[i])) {
                return false;
            }
            if (JmqttConst.WILDCARD_SINGLE.equals(g[i])) {
                continue;
            }
            if (JmqttConst.WILDCARD_SINGLE.equals(r[i]) || !g[i].equals(r[i])) {
                return false;
            }
        }
        return g.length == r.length;
    }

    /** 具体度：精确 > 单层通配 > 多层通配，用于同优先级规则排序 */
    public static int specificity(String filter) {
        String f = stripShare(filter);
        if (f == null) {
            return -1;
        }
        int score = f.split("/", -1).length * 4;
        if (f.contains(JmqttConst.WILDCARD_MULTY)) {
            score -= 2;
        }
        if (f.contains(JmqttConst.WILDCARD_SINGLE)) {
            score -= 1;
        }
        return score;
    }
}
