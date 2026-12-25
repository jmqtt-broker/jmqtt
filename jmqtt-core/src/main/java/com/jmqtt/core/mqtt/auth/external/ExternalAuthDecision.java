package com.jmqtt.core.mqtt.auth.external;

import lombok.Getter;
import lombok.Setter;

/** 外部 HTTP 认证判定结果 */
@Getter
@Setter
public class ExternalAuthDecision {

    /** 是否放行；skipped=true 时由调用方按本地策略决定 */
    private boolean allowed;
    /** 是否未调用外部服务（功能关闭 / 内置管理员豁免 / 匿名连接） */
    private boolean skipped;
    /** 是否为明确的业务判定（200 allow / 401 / 403），仅此类结果可缓存 */
    private boolean cacheable;
    /** 是否来自认证缓存 */
    private boolean fromCache;
    /** 判定原因（error 表示超时/连接失败/5xx/非 JSON，走 failPolicy） */
    private String reason;
    /** 外部服务返回的 message（截断 200 字符） */
    private String message;
    /** 外部服务响应体预览（截断 200 字符，仅测试接口使用） */
    private String responsePreview;
    /** HTTP 状态码，未收到响应为 0 */
    private int httpStatus;
    /** 调用耗时（毫秒，缓存命中为 0） */
    private long elapsedMs;
    /** 实际发送的 JSON 请求体（仅测试接口返回，认证链路不填充） */
    private String renderedBody;

    public static ExternalAuthDecision skip(String reason) {
        ExternalAuthDecision d = new ExternalAuthDecision();
        d.setSkipped(true);
        d.setAllowed(true);
        d.setReason(reason);
        return d;
    }

    public static ExternalAuthDecision of(boolean allowed, boolean cacheable, String reason,
                                          String message, int httpStatus, long elapsedMs) {
        ExternalAuthDecision d = new ExternalAuthDecision();
        d.setAllowed(allowed);
        d.setCacheable(cacheable);
        d.setReason(reason);
        d.setMessage(message);
        d.setHttpStatus(httpStatus);
        d.setElapsedMs(elapsedMs);
        return d;
    }

    public ExternalAuthDecision withPreview(String preview) {
        this.responsePreview = preview == null ? "" : ExternalAuthTemplate.truncate(preview, 200);
        return this;
    }
}
