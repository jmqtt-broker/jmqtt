package com.jmqtt.boot.starter.session;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class UserInfo {

    private String username;

    private String nickname;

    private String token;

    public static UserInfo of(String username, String nickname, String token) {
        UserInfo userVo = new UserInfo();
        userVo.setUsername(username);
        userVo.setNickname(nickname);
        userVo.setToken(token);
        return userVo;
    }

}
