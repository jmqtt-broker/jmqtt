package com.jmqtt.core.cluster;

import java.math.BigInteger;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Locale;

/**
 * IP 精确地址与 CIDR 网段匹配工具（支持 IPv4 / IPv6，禁止 DNS 查询）。
 */
public final class IpMatcher {

    private IpMatcher() {
    }

    /** 校验精确 IP 或 CIDR 是否合法 */
    public static boolean isValidSpec(String spec) {
        if (spec == null || spec.isBlank()) {
            return false;
        }
        String s = spec.trim();
        int slash = s.indexOf('/');
        if (slash < 0) {
            return parseLiteral(s) != null;
        }
        String ipPart = s.substring(0, slash);
        String prefixPart = s.substring(slash + 1);
        byte[] ip = parseLiteral(ipPart);
        if (ip == null || prefixPart.isEmpty() || !isDigits(prefixPart)) {
            return false;
        }
        int prefix;
        try {
            prefix = Integer.parseInt(prefixPart);
        } catch (NumberFormatException e) {
            return false;
        }
        int maxBits = ip.length * 8;
        if (prefix < 0 || prefix > maxBits) {
            return false;
        }
        // CIDR 主机位应为 0；若非 0 则按网络地址规整后匹配，这里允许输入并规整
        return true;
    }

    /** 规整 IP/CIDR 写法：精确 IP 归一化，CIDR 将主机位清零；非法返回 null */
    public static String normalizeSpec(String spec) {
        if (spec == null || spec.isBlank()) {
            return null;
        }
        String s = spec.trim();
        int slash = s.indexOf('/');
        if (slash < 0) {
            byte[] ip = parseLiteral(s);
            if (ip == null) {
                return null;
            }
            try {
                return InetAddress.getByAddress(ip).getHostAddress();
            } catch (UnknownHostException e) {
                return null;
            }
        }
        byte[] ip = parseLiteral(s.substring(0, slash));
        String prefixPart = s.substring(slash + 1);
        if (ip == null || !isDigits(prefixPart)) {
            return null;
        }
        int prefix;
        try {
            prefix = Integer.parseInt(prefixPart);
        } catch (NumberFormatException e) {
            return null;
        }
        int bits = ip.length * 8;
        if (prefix < 0 || prefix > bits) {
            return null;
        }
        BigInteger mask = prefix == 0 ? BigInteger.ZERO
                : BigInteger.ONE.shiftLeft(bits - prefix).subtract(BigInteger.ONE).not();
        BigInteger net = new BigInteger(1, ip).and(mask);
        byte[] raw = net.toByteArray();
        byte[] normalized = new byte[ip.length];
        int copy = Math.min(raw.length, ip.length);
        System.arraycopy(raw, raw.length - copy, normalized, ip.length - copy, copy);
        try {
            return InetAddress.getByAddress(normalized).getHostAddress() + "/" + prefix;
        } catch (UnknownHostException e) {
            return null;
        }
    }

    /** 判断 IP 是否命中精确地址或 CIDR 网段；任一参数非法返回 false */
    public static boolean matches(String spec, String remoteIp) {
        if (spec == null || remoteIp == null) {
            return false;
        }
        byte[] target = parseLiteral(remoteIp.trim());
        if (target == null) {
            return false;
        }
        String s = spec.trim();
        int slash = s.indexOf('/');
        if (slash < 0) {
            byte[] exact = parseLiteral(s);
            return exact != null && java.util.Arrays.equals(exact, target);
        }
        byte[] network = parseLiteral(s.substring(0, slash));
        String prefixPart = s.substring(slash + 1);
        if (network == null || !isDigits(prefixPart) || network.length != target.length) {
            return false;
        }
        int prefix;
        try {
            prefix = Integer.parseInt(prefixPart);
        } catch (NumberFormatException e) {
            return false;
        }
        int bits = target.length * 8;
        if (prefix < 0 || prefix > bits) {
            return false;
        }
        if (prefix == 0) {
            return true;
        }
        BigInteger a = new BigInteger(1, target);
        BigInteger b = new BigInteger(1, network);
        return a.xor(b).shiftRight(bits - prefix).signum() == 0;
    }

    /** 从连接地址（可能带端口或方括号）提取规范化 IP 字符串；无法解析返回原字符串 */
    public static String normalizeIp(String raw) {
        if (raw == null || raw.isBlank()) {
            return "";
        }
        String s = raw.trim();
        if (s.startsWith("[")) {
            int end = s.indexOf(']');
            if (end > 0) {
                s = s.substring(1, end);
            }
        }
        byte[] parsed = parseLiteral(s);
        if (parsed == null) {
            int colon = s.lastIndexOf(':');
            if (colon > 0 && isDigits(s.substring(colon + 1))) {
                byte[] withoutPort = parseLiteral(s.substring(0, colon));
                if (withoutPort != null) {
                    parsed = withoutPort;
                }
            }
        }
        if (parsed == null) {
            return s;
        }
        try {
            return InetAddress.getByAddress(parsed).getHostAddress();
        } catch (UnknownHostException e) {
            return s;
        }
    }

    /** 只解析 IP 字面量，绝不触发 DNS；IPv4-mapped IPv6 归一化为 IPv4 */
    private static byte[] parseLiteral(String text) {
        if (text == null || text.isBlank() || text.indexOf('%') >= 0) {
            return null;
        }
        String s = text.trim().toLowerCase(Locale.ROOT);
        if (s.indexOf(':') < 0) {
            return parseIpv4(s);
        }
        if (!s.matches("[0-9a-f:.]+")) {
            return null;
        }
        try {
            InetAddress addr = InetAddress.getByName(s);
            byte[] bytes = addr.getAddress();
            // JDK 对 ::ffff:a.b.c.d 直接返回 Inet4Address；对纯 IPv6 字面量再做手工 unmap
            if (addr instanceof Inet6Address) {
                return unmapIpv4(bytes);
            }
            return bytes.length == 4 ? bytes : null;
        } catch (UnknownHostException e) {
            return null;
        }
    }

    private static byte[] parseIpv4(String s) {
        String[] parts = s.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        byte[] bytes = new byte[4];
        for (int i = 0; i < 4; i++) {
            if (!isDigits(parts[i]) || parts[i].length() > 3) {
                return null;
            }
            int v = Integer.parseInt(parts[i]);
            if (v < 0 || v > 255) {
                return null;
            }
            bytes[i] = (byte) v;
        }
        return bytes;
    }

    private static byte[] unmapIpv4(byte[] bytes) {
        if (bytes.length != 16) {
            return bytes;
        }
        for (int i = 0; i < 10; i++) {
            if (bytes[i] != 0) return bytes;
        }
        if (bytes[10] != (byte) 0xff || bytes[11] != (byte) 0xff) {
            return bytes;
        }
        byte[] ipv4 = new byte[4];
        System.arraycopy(bytes, 12, ipv4, 0, 4);
        return ipv4;
    }

    private static boolean isDigits(String s) {
        if (s == null || s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }
}
