package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class UserUpdateForm {

    /** 明文密码，留空/null 表示不修改密码 */
    private String password;

    /** null 表示不修改 superuser */
    private Boolean superuser;

    /** null 表示不修改启用状态 */
    private Boolean enabled;

    /** null 表示不修改备注 */
    private String remark;
}
