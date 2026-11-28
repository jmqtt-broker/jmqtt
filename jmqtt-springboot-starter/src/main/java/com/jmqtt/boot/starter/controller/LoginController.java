package com.jmqtt.boot.starter.controller;

import cn.hutool.core.lang.UUID;
import cn.hutool.core.util.StrUtil;
import cn.hutool.crypto.SecureUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.LoginForm;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.boot.starter.session.TokenIgnore;
import com.jmqtt.boot.starter.session.UserInfo;
import com.jmqtt.boot.starter.session.store.WebSessionCache;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseCookie;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
@RequestMapping(JConst.contextPath)
public class LoginController {

    private final WebSessionCache webSessionCache;

    @PostMapping({"login"})
    @TokenIgnore
    public ResponseEntity<UserInfo> login(@RequestBody LoginForm loginForm) {
        String username = loginForm.getUsername();
        String password = loginForm.getPassword();
        if (StrUtil.isBlank(username) || StrUtil.isBlank(password)) {
            throw new JmqttWebException("用户名或密码不能为空");
        }
        // 先使用配置文件中的账号
        BrokerConfig config = JmqttContext.getJmqttConfig().getBroker();
        String user = config.getUser();
        String pwd = config.getPassword();
        if (!user.equals(username) || !password.equalsIgnoreCase(SecureUtil.md5(pwd))) {
            throw new JmqttWebException("用户名或密码错误");
        }
        String token = UUID.fastUUID().toString();
        UserInfo userInfo = UserInfo.of(username, "管理员", token);
        webSessionCache.put(token, userInfo);
        ResponseCookie cookie = ResponseCookie.from(JConst.JMQ_TOKEN_NAME, token)
                .path("/").maxAge(86400).sameSite("Lax").httpOnly(true).build();
        return ResponseEntity.ok().header(HttpHeaders.SET_COOKIE, cookie.toString()).body(userInfo);
    }

    @GetMapping("/me")
    public UserInfo me() {
        return CurrentUser.get();
    }

    @PostMapping({"logout"})
    public ResponseEntity<String> logout() {
        String token = CurrentUser.getToken();
        webSessionCache.remove(token);
        return ResponseEntity.ok("success");
    }

}
