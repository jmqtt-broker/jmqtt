package com.jmqtt.boot.starter.pojo.vo;

import com.jmqtt.core.cluster.BlacklistEntry;
import lombok.Data;

/** 黑名单规则视图 */
@Data
public class BlacklistEntryVO {

    private String id;
    private String type;
    private String value;
    private boolean enabled;
    /** 过期时间戳（毫秒），0 表示永久 */
    private long expireAt;
    private String reason;
    private String createdBy;
    private String updatedBy;
    private long createTime;
    private long updateTime;
    /** active / disabled / expired */
    private String status;

    public static BlacklistEntryVO of(BlacklistEntry entry) {
        BlacklistEntryVO vo = new BlacklistEntryVO();
        vo.setId(entry.getId());
        vo.setType(entry.getType());
        vo.setValue(entry.getValue());
        vo.setEnabled(entry.isEnabled());
        vo.setExpireAt(entry.getExpireAt());
        vo.setReason(entry.getReason());
        vo.setCreatedBy(entry.getCreatedBy());
        vo.setUpdatedBy(entry.getUpdatedBy());
        vo.setCreateTime(entry.getCreateTime());
        vo.setUpdateTime(entry.getUpdateTime());
        long now = System.currentTimeMillis();
        if (!entry.isEnabled()) {
            vo.setStatus("disabled");
        } else if (entry.isExpired(now)) {
            vo.setStatus("expired");
        } else {
            vo.setStatus("active");
        }
        return vo;
    }
}
