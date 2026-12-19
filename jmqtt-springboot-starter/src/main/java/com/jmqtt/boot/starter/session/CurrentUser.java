package com.jmqtt.boot.starter.session;

import java.util.Optional;

public class CurrentUser {

    public static InheritableThreadLocal<UserInfo> threadLocal = new InheritableThreadLocal<>();

    private CurrentUser() {
    }

    public static void set(UserInfo userInfo) {
        threadLocal.set(userInfo);
    }

    public static UserInfo get() {
        return Optional.ofNullable(threadLocal.get()).orElseGet(UserInfo::new);
    }

    public static void remove() {
        threadLocal.remove();
    }

    public static String getUsername() {
        return get().getUsername();
    }

    public static String getNickname() {
        return get().getNickname();
    }

    public static String getToken() {
        return get().getToken();
    }

    public static boolean isSuperuser() {
        return get().isSuperuser();
    }

}
