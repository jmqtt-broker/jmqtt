package com.jmqtt.core.mqtt.store.persist.po;

import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.*;

@Getter
@Setter
@TableName("jmqtt_user")
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class UserDO {

    @TableId
    private Long id;

    private String username;

    private byte[] passwordHashSha1;

    private byte[] passwordHashSha256;

    private byte[] passwordHashSha512;

    private byte[] salt;

    private Integer iterations;

    private Boolean enabled;

    private String remark;

    private Long createTime;

    private Long updateTime;
}
