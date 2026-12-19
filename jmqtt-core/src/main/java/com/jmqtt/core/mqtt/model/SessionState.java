
package com.jmqtt.core.mqtt.model;

import cn.hutool.json.JSONUtil;
import lombok.*;

import java.util.Map;

/**
 * 会话状态
 */
@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class SessionState {

    private String brokerId;

    private String clientId;

    /** CONNECT 报文携带的用户名（未携带/匿名连接为 null） */
    private String username;

    private StateEnum state;

    private Long onlineTime;

    private Long offlineTime;

    /** 会话过期时间（毫秒时间戳）：离线 cleanStart=false 时为 offlineTime + 会话超时；cleanStart=true 离线后即为离线时刻；在线为 null */
    private Long expireTime;

    private Map<Integer, Object> propertyMap;

    private Integer version;

    private String address;

    private Boolean cleanStart;

    private Integer keepalive;

    public SessionState(String clientId, StateEnum state) {
        this.clientId = clientId;
        this.state = state;
    }

    @Override
    public String toString() {
        return JSONUtil.toJsonStr(this);
    }

    @Getter
    public enum StateEnum {
        /**
         * 从未连接过或之前连接过但cleanStart=1的
         */
        NEVER_CONNECTED("NEVER_CONNECTED"),
        /**
         * 在线
         */
        ONLINE("ONLINE"),
        /**
         * cleanStart=0，已离线的
         */
        OFFLINE("OFFLINE"),
        ;

        private String code;

        StateEnum(String code) {
            this.code = code;
        }

    }
}
