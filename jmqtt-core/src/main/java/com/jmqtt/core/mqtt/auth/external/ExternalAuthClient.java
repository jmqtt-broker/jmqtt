package com.jmqtt.core.mqtt.auth.external;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.client5.http.ssl.SSLConnectionSocketFactory;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.client5.http.socket.ConnectionSocketFactory;
import org.apache.hc.client5.http.socket.PlainConnectionSocketFactory;
import org.apache.hc.core5.http.config.Registry;
import org.apache.hc.core5.http.config.RegistryBuilder;
import org.apache.hc.core5.ssl.SSLContexts;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/**
 * 外部 HTTP 认证客户端：HttpClient5 连接池 + POST JSON 模板渲染 + Caffeine 认证缓存 + 统计。
 * 常规 CONNECT 与 SCRAM 增强认证共用此单例；配置变更由配置指纹驱动懒重建。
 */
@Slf4j
public final class ExternalAuthClient {

    private static final ExternalAuthClient INSTANCE = new ExternalAuthClient();

    private static final Set<String> FORBIDDEN_HEADERS = Set.of(
            "host", "content-length", "connection", "transfer-encoding"
    );

    private static final Expiry<String, CachedDecision> CACHE_EXPIRY = new Expiry<>() {
        @Override
        public long expireAfterCreate(String key, CachedDecision value, long currentTime) {
            return TimeUnit.MILLISECONDS.toNanos(Math.max(0, value.getTtlMillis()));
        }

        @Override
        public long expireAfterUpdate(String key, CachedDecision value, long currentTime, long currentDuration) {
            return TimeUnit.MILLISECONDS.toNanos(Math.max(0, value.getTtlMillis()));
        }

        @Override
        public long expireAfterRead(String key, CachedDecision value, long currentTime, long currentDuration) {
            return currentDuration;
        }
    };

    private final ReentrantLock poolLock = new ReentrantLock();
    private final ReentrantLock cacheLock = new ReentrantLock();

    private volatile PoolHolder currentPool;
    private volatile String currentPoolFp = "";

    private volatile Cache<String, CachedDecision> authCache;
    private volatile String cacheConfigFp = "";

    private final LongAdder total = new LongAdder();
    private final LongAdder allowCount = new LongAdder();
    private final LongAdder denyCount = new LongAdder();
    private final LongAdder errorCount = new LongAdder();
    private final LongAdder timeoutCount = new LongAdder();
    private final LongAdder cacheHit = new LongAdder();
    private final LongAdder cacheMiss = new LongAdder();

    private ExternalAuthClient() {
    }

    public static ExternalAuthClient getInstance() {
        return INSTANCE;
    }

    /**
     * 执行外部 HTTP 认证。未启用、内置管理员豁免、匿名连接由调用方提前 skip，
     * 本方法仅处理真正需要调用外部服务的场景。
     */
    public ExternalAuthDecision verify(ExternalAuthContext ctx) {
        BrokerConfig broker = JmqttContext.getJmqttConfig() == null ? null
                : JmqttContext.getJmqttConfig().getBroker();
        ExternalAuthConfig cfg = broker == null ? null : broker.getExternalAuth();
        if (cfg == null || !cfg.isEnabled()) {
            return ExternalAuthDecision.skip("disabled");
        }
        return verify(cfg, ctx, false);
    }

    /** 按给定配置执行认证；collectBody=true 时在结果中附带渲染后的请求体（测试接口用） */
    public ExternalAuthDecision verify(ExternalAuthConfig cfg, ExternalAuthContext ctx, boolean collectBody) {
        if (cfg == null || !cfg.isEnabled()) {
            return ExternalAuthDecision.skip("disabled");
        }
        total.increment();
        String url = cfg.getUrl() == null ? "" : cfg.getUrl().trim();
        if (!isValidUrl(url)) {
            return failPolicyDecision(cfg, "invalid_url", "外部认证 URL 非法，仅允许 http/https", 0);
        }
        String body;
        try {
            body = ExternalAuthTemplate.render(cfg.getBodyTemplate(), ctx);
        } catch (Exception e) {
            log.warn("[ExternalAuth] render template failed, clientId={}, error={}",
                    ctx.getClientId(), e.getMessage());
            return failPolicyDecision(cfg, "template_error", "请求体模板渲染失败", 0);
        }

        if (collectBody) {
            ExternalAuthDecision probe = doHttp(cfg, url, body, true);
            probe.setRenderedBody(body);
            return probe;
        }

        if (!cfg.isCacheEnabled() || cfg.getCacheMaxSize() <= 0) {
            return doHttp(cfg, url, body, false);
        }

        Cache<String, CachedDecision> cache = ensureCache(cfg);
        String key = cacheKey(cfg, body, ctx.getRemoteIp());
        CachedDecision cached = cache.getIfPresent(key);
        if (cached != null) {
            cacheHit.increment();
            ExternalAuthDecision decision = cached.toDecision();
            decision.setFromCache(true);
            return decision;
        }
        cacheMiss.increment();
        CachedDecision computed = cache.get(key, k -> doHttpCached(cfg, url, body));
        if (computed.getTtlMillis() <= 0) {
            cache.invalidate(key);
        }
        return computed.toDecision();
    }

    private CachedDecision doHttpCached(ExternalAuthConfig cfg, String url, String body) {
        ExternalAuthDecision d = doHttp(cfg, url, body, false);
        long ttlMillis = 0;
        if (d.isCacheable()) {
            ttlMillis = d.isAllowed()
                    ? Math.max(0, cfg.getCacheSuccessTtlSec()) * 1000L
                    : Math.max(0, cfg.getCacheDenyTtlSec()) * 1000L;
        }
        return CachedDecision.of(d, ttlMillis);
    }

    private ExternalAuthDecision failPolicyDecision(ExternalAuthConfig cfg, String reason,
                                                    String message, long elapsedMs) {
        errorCount.increment();
        boolean allow = ExternalAuthConfig.FAIL_ALLOW.equalsIgnoreCase(cfg.getFailPolicy());
        if (allow) {
            allowCount.increment();
        } else {
            denyCount.increment();
        }
        log.warn("[ExternalAuth] error reason={}, failPolicy={}, allowed={}, elapsedMs={}, message={}",
                reason, cfg.getFailPolicy(), allow, elapsedMs, message);
        return ExternalAuthDecision.of(allow, false, reason, message, 0, elapsedMs);
    }

    private ExternalAuthDecision doHttp(ExternalAuthConfig cfg, String url, String body, boolean forTest) {
        long start = System.nanoTime();
        PoolHolder holder;
        if (forTest) {
            holder = buildPool(cfg);
        } else {
            holder = ensurePool(cfg);
        }
        try {
            int maxAttempts = Math.max(0, Math.min(2, cfg.getRetries())) + 1;
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                HttpPost post = new HttpPost(url);
                post.setEntity(new StringEntity(body, ContentType.APPLICATION_JSON));
                applyHeaders(post, cfg.getHeaders());
                try (CloseableHttpResponse response = holder.client.execute(post)) {
                    int status = response.getCode();
                    String respBody = readBody(response.getEntity(), ExternalAuthTemplate.MAX_BODY_BYTES);
                    long elapsedMs = elapsedMillis(start);
                    if (status == 200) {
                        Boolean allow = ExternalAuthTemplate.parseAllow(respBody);
                        if (allow == null) {
                            return failPolicyDecision(cfg, "invalid_response", "响应非 JSON 或缺少 allow 字段", elapsedMs)
                                    .withPreview(respBody);
                        }
                        String message = ExternalAuthTemplate.parseMessage(respBody);
                        if (allow) {
                            if (!forTest) allowCount.increment();
                            log.debug("[ExternalAuth] allowed, url={}, status=200, elapsedMs={}", url, elapsedMs);
                            return ExternalAuthDecision.of(true, true, "allow", message, status, elapsedMs)
                                    .withPreview(respBody);
                        }
                        if (!forTest) denyCount.increment();
                        log.warn("[ExternalAuth] denied, url={}, status=200, elapsedMs={}, message={}",
                                url, elapsedMs, message);
                        return ExternalAuthDecision.of(false, true, "deny", message, status, elapsedMs)
                                .withPreview(respBody);
                    }
                    if (status == 401 || status == 403) {
                        if (!forTest) denyCount.increment();
                        String message = ExternalAuthTemplate.parseMessage(respBody);
                        log.warn("[ExternalAuth] denied by status, url={}, status={}, elapsedMs={}",
                                url, status, elapsedMs);
                        return ExternalAuthDecision.of(false, true, "deny", message, status, elapsedMs)
                                .withPreview(respBody);
                    }
                    return failPolicyDecision(cfg, "http_status", "HTTP 状态 " + status, elapsedMs)
                            .withPreview(respBody);
                } catch (ConnectException e) {
                    if (attempt < maxAttempts) {
                        log.debug("[ExternalAuth] connect retry {}/{} for url={}", attempt, maxAttempts, url);
                        continue;
                    }
                    return failPolicyDecision(cfg, "connect_error", "连接外部服务失败", elapsedMillis(start));
                } catch (IOException e) {
                    String msg = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                    if (msg.toLowerCase(Locale.ROOT).contains("timeout")) {
                        if (!forTest) timeoutCount.increment();
                        return failPolicyDecision(cfg, "timeout", "外部服务响应超时", elapsedMillis(start));
                    }
                    return failPolicyDecision(cfg, "io_error", "外部服务请求失败", elapsedMillis(start));
                }
            }
        } finally {
            if (forTest) {
                holder.close();
            }
        }
        return failPolicyDecision(cfg, "connect_error", "连接外部服务失败", elapsedMillis(start));
    }

    private static void applyHeaders(HttpPost post, java.util.List<ExternalAuthConfig.Header> headers) {
        if (headers == null) return;
        for (ExternalAuthConfig.Header h : headers) {
            if (h == null || h.getName() == null || h.getName().isBlank()) continue;
            String name = h.getName().trim();
            if (FORBIDDEN_HEADERS.contains(name.toLowerCase(Locale.ROOT))) continue;
            post.setHeader(name, h.getValue() == null ? "" : h.getValue());
        }
    }

    private static String readBody(org.apache.hc.core5.http.HttpEntity entity, int limit) {
        if (entity == null) return "";
        long declared = entity.getContentLength();
        if (declared > limit) return null;
        try (InputStream in = entity.getContent()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[4096];
            int n;
            while ((n = in.read(buf)) != -1) {
                if (out.size() + n > limit) {
                    return null;
                }
                out.write(buf, 0, n);
            }
            return out.toString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            return null;
        }
    }

    private PoolHolder ensurePool(ExternalAuthConfig cfg) {
        String fp = cfg.clientFingerprint();
        PoolHolder holder = currentPool;
        if (holder != null && fp.equals(currentPoolFp)) {
            return holder;
        }
        poolLock.lock();
        try {
            if (currentPool != null && fp.equals(currentPoolFp)) {
                return currentPool;
            }
            PoolHolder old = currentPool;
            currentPool = buildPool(cfg);
            currentPoolFp = fp;
            if (old != null) {
                Thread.startVirtualThread(old::close);
            }
            return currentPool;
        } finally {
            poolLock.unlock();
        }
    }

    private static PoolHolder buildPool(ExternalAuthConfig cfg) {
        Registry<ConnectionSocketFactory> registry;
        try {
            ConnectionSocketFactory sslFactory;
            if (cfg.isTlsInsecureSkipVerify()) {
                log.warn("[ExternalAuth] TLS certificate verification disabled (test only)");
                var sslContext = SSLContexts.custom()
                        .loadTrustMaterial(null, (chain, authType) -> true)
                        .build();
                sslFactory = new SSLConnectionSocketFactory(sslContext, NoopHostnameVerifier.INSTANCE);
            } else {
                sslFactory = SSLConnectionSocketFactory.getSocketFactory();
            }
            registry = RegistryBuilder.<ConnectionSocketFactory>create()
                    .register("http", PlainConnectionSocketFactory.getSocketFactory())
                    .register("https", sslFactory)
                    .build();
        } catch (Exception e) {
            throw new IllegalStateException("初始化外部认证 TLS 上下文失败", e);
        }

        ConnectionConfig connConfig = ConnectionConfig.custom()
                .setConnectTimeout(Timeout.ofMilliseconds(Math.max(100, cfg.getConnectTimeoutMs())))
                .setTimeToLive(TimeValue.ofMilliseconds(Math.max(1000, cfg.getMaxConnLifeMs())))
                .setValidateAfterInactivity(TimeValue.ofMilliseconds(Math.max(0, cfg.getValidateAfterInactivityMs())))
                .build();
        PoolingHttpClientConnectionManager cm = new PoolingHttpClientConnectionManager(registry);
        cm.setMaxTotal(Math.max(1, cfg.getPoolMaxTotal()));
        cm.setDefaultMaxPerRoute(Math.max(1, cfg.getPoolMaxPerRoute()));
        cm.setDefaultConnectionConfig(connConfig);
        cm.setValidateAfterInactivity(TimeValue.ofMilliseconds(Math.max(0, cfg.getValidateAfterInactivityMs())));

        RequestConfig requestConfig = RequestConfig.custom()
                .setConnectTimeout(Timeout.ofMilliseconds(Math.max(100, cfg.getConnectTimeoutMs())))
                .setConnectionRequestTimeout(Timeout.ofMilliseconds(Math.max(50, cfg.getLeaseTimeoutMs())))
                .setResponseTimeout(Timeout.ofMilliseconds(Math.max(100, cfg.getResponseTimeoutMs())))
                .build();

        CloseableHttpClient client = HttpClients.custom()
                .setConnectionManager(cm)
                .setDefaultRequestConfig(requestConfig)
                .disableAutomaticRetries()
                .build();

        long idleMs = Math.max(1000, cfg.getIdleTimeoutMs());
        ScheduledExecutorService reaper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "jmqtt-external-auth-idle-reaper");
            t.setDaemon(true);
            return t;
        });
        reaper.scheduleWithFixedDelay(() -> {
            try {
                cm.closeIdle(TimeValue.ofMilliseconds(idleMs));
                cm.closeExpired();
            } catch (Exception ignored) {
            }
        }, idleMs, Math.min(idleMs, 60_000L), TimeUnit.MILLISECONDS);
        return new PoolHolder(client, cm, reaper);
    }

    private Cache<String, CachedDecision> ensureCache(ExternalAuthConfig cfg) {
        String fp = cfg.isCacheEnabled() + "|" + cfg.getCacheMaxSize();
        Cache<String, CachedDecision> c = authCache;
        if (c != null && fp.equals(cacheConfigFp)) {
            return c;
        }
        cacheLock.lock();
        try {
            if (authCache != null && fp.equals(cacheConfigFp)) {
                return authCache;
            }
            Cache<String, CachedDecision> old = authCache;
            authCache = Caffeine.newBuilder()
                    .maximumSize(Math.max(100, cfg.getCacheMaxSize()))
                    .expireAfter(CACHE_EXPIRY)
                    .build();
            cacheConfigFp = fp;
            if (old != null) {
                old.invalidateAll();
            }
            return authCache;
        } finally {
            cacheLock.unlock();
        }
    }

    public void clearCache() {
        Cache<String, CachedDecision> c = authCache;
        if (c != null) {
            c.invalidateAll();
        }
    }

    /** 只读统计快照，供管理端展示 */
    public Map<String, Object> stats() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("total", total.sum());
        m.put("allow", allowCount.sum());
        m.put("deny", denyCount.sum());
        m.put("error", errorCount.sum());
        m.put("timeout", timeoutCount.sum());
        m.put("cacheHit", cacheHit.sum());
        m.put("cacheMiss", cacheMiss.sum());
        Cache<String, CachedDecision> c = authCache;
        m.put("cacheSize", c == null ? 0 : c.estimatedSize());
        PoolHolder h = currentPool;
        if (h != null) {
            var s = h.cm.getTotalStats();
            m.put("poolActive", s.getLeased());
            m.put("poolAvailable", s.getAvailable());
            m.put("poolPending", s.getPending());
        } else {
            m.put("poolActive", 0);
            m.put("poolAvailable", 0);
            m.put("poolPending", 0);
        }
        return m;
    }

    /** Broker 关闭时释放连接池与调度器 */
    public void close() {
        poolLock.lock();
        try {
            PoolHolder old = currentPool;
            currentPool = null;
            currentPoolFp = "";
            if (old != null) old.close();
        } finally {
            poolLock.unlock();
        }
        clearCache();
    }

    public static boolean isValidUrl(String url) {
        if (url == null || url.isBlank() || url.length() > 1024) return false;
        try {
            URI uri = URI.create(url);
            String scheme = uri.getScheme();
            return ("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme))
                    && uri.getHost() != null && !uri.getHost().isBlank();
        } catch (Exception e) {
            return false;
        }
    }

    private static String cacheKey(ExternalAuthConfig cfg, String renderedBody, String remoteIp) {
        String raw = cfg.cacheFingerprint() + "\n" + renderedBody + "\n" + (remoteIp == null ? "" : remoteIp);
        return sha256Hex(raw);
    }

    private static String sha256Hex(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static long elapsedMillis(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    private static final class PoolHolder {
        final CloseableHttpClient client;
        final PoolingHttpClientConnectionManager cm;
        final ScheduledExecutorService reaper;

        PoolHolder(CloseableHttpClient client, PoolingHttpClientConnectionManager cm,
                   ScheduledExecutorService reaper) {
            this.client = client;
            this.cm = cm;
            this.reaper = reaper;
        }

        void close() {
            try {
                reaper.shutdownNow();
            } catch (Exception ignored) {
            }
            try {
                client.close();
            } catch (Exception ignored) {
            }
        }
    }

    private static final class CachedDecision {
        private final ExternalAuthDecision decision;
        private final long ttlMillis;

        private CachedDecision(ExternalAuthDecision decision, long ttlMillis) {
            this.decision = decision;
            this.ttlMillis = ttlMillis;
        }

        static CachedDecision of(ExternalAuthDecision d, long ttlMillis) {
            return new CachedDecision(d, ttlMillis);
        }

        long getTtlMillis() {
            return ttlMillis;
        }

        ExternalAuthDecision toDecision() {
            ExternalAuthDecision copy = ExternalAuthDecision.of(
                    decision.isAllowed(), decision.isCacheable(), decision.getReason(),
                    decision.getMessage(), decision.getHttpStatus(), decision.getElapsedMs());
            copy.setResponsePreview(decision.getResponsePreview());
            return copy;
        }
    }

    private static final class HttpPost extends org.apache.hc.client5.http.classic.methods.HttpPost {
        HttpPost(String uri) {
            super(uri);
        }
    }
}
