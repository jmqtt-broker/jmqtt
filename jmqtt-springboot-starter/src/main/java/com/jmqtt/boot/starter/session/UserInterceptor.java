package com.jmqtt.boot.starter.session;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.session.store.WebSessionCache;
import com.jmqtt.core.cluster.ClusterUserStore;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Arrays;
import java.util.Optional;

@Slf4j
@RequiredArgsConstructor
public class UserInterceptor implements HandlerInterceptor {

    private final WebSessionCache webSessionCache;

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {

        if (handler instanceof HandlerMethod handlerMethod) {
            TokenIgnore ignore = handlerMethod.getMethodAnnotation(TokenIgnore.class);
            if (ignore == null) {
                ignore = handlerMethod.getBeanType().getAnnotation(TokenIgnore.class);
            }
            if (ignore != null) {
                return true;
            }
            String token = getToken(request, JConst.JMQ_TOKEN_NAME);
            if (StrUtil.isBlank(token)) {
                throw new JmqttWebException("token不能为空");
            }
            UserInfo userInfo = webSessionCache.get(token);
            if (userInfo == null) {
                throw new JmqttWebException("token失效");
            }
            // 账户被禁用后，已登录会话立即失效；userCache 未就绪（cred == null）时不拦截，兼容冷启动配置账户
            ClusterUserStore.UserCredentials cred = ClusterUserStore.get(userInfo.getUsername());
            if (cred != null && !cred.isEnabled()) {
                webSessionCache.remove(token);
                throw new JmqttWebException("账户已被禁用");
            }
            CurrentUser.set(userInfo);
        }
        return true;
    }

    private String getToken(HttpServletRequest request, String name) {
        String token = request.getHeader(name);
        if (StrUtil.isBlank(token)) {
            token = getCookie(request, name);
            if (StrUtil.isBlank(token)) {
                token = request.getParameter(name);
                if (StrUtil.isBlank(token)) {
                    token = request.getParameter(name);
                }
            }
        }

        return token;
    }

    private String getCookie(HttpServletRequest request, String key) {
        Cookie[] cookies = request.getCookies();
        if (cookies != null) {
            Optional<Cookie> op = Arrays.stream(cookies).filter(c -> key.equals(c.getName())).findAny();
            if (op.isPresent()) {
                return op.get().getValue();
            }
        }
        return null;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, @Nullable Exception ex) throws Exception {
        CurrentUser.remove();
        HandlerInterceptor.super.afterCompletion(request, response, handler, ex);
    }
}
