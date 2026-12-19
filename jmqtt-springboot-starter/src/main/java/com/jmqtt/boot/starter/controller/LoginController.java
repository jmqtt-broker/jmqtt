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
import com.jmqtt.core.cluster.ClusterUserStore;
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
        // 优先走 userCache：前端传 md5(password)，与凭据中的 passwordMd5 比对
        ClusterUserStore.UserCredentials cred = ClusterUserStore.get(username);
        boolean superuser;
        String nickname;
        if (cred != null) {
            if (!cred.isEnabled() || !ClusterUserStore.verifyPasswordMd5(username, password)) {
                throw new JmqttWebException("用户名或密码错误");
            }
            superuser = cred.isSuperuser();
            nickname = cred.getRemark() != null && !cred.getRemark().isEmpty() ? cred.getRemark() : username;
        } else {
            // 集群未就绪或 userCache 无此用户时，回退到配置文件账号（兼容冷启动窗口）
            BrokerConfig config = JmqttContext.getJmqttConfig().getBroker();
            String user = config.getUser();
            String pwd = config.getPassword();
            if (!user.equals(username) || !password.equalsIgnoreCase(SecureUtil.md5(pwd))) {
                throw new JmqttWebException("用户名或密码错误");
            }
            superuser = true;
            nickname = "管理员";
        }
        String token = UUID.fastUUID().toString();
        UserInfo userInfo = UserInfo.of(username, nickname, token, superuser);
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
