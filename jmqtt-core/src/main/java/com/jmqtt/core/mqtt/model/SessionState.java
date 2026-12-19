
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

    private StateEnum state;

    private Long onlineTime;

    private Long offlineTime;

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
