package com.jmqtt.boot.starter.session;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class UserInfo {

    private String username;

    private String nickname;

    private String token;

    private boolean superuser;

    public static UserInfo of(String username, String nickname, String token) {
        return of(username, nickname, token, false);
    }

    public static UserInfo of(String username, String nickname, String token, boolean superuser) {
        UserInfo userVo = new UserInfo();
        userVo.setUsername(username);
        userVo.setNickname(nickname);
        userVo.setToken(token);
        userVo.setSuperuser(superuser);
        return userVo;
    }

}
