package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

import java.util.List;
import java.util.Map;

/** 数据桥接器 VO（凭证明文回显，与页面显示切换按钮配合） */
@Getter
@Setter
public class BridgeVO {

    private String id;
    private String name;
    private String type;
    private boolean enabled;
    private Map<String, String> config;
    /** 由服务内部决策，页面仅展示不提供选择 */
    private String ownerBrokerId;
    private boolean implemented;
    private String status;
    private String lastError;
    private long lastConnectedAt;
    private long success;
    private long failed;
    private long retried;
    private long dropped;
    private long createdAt;
    private long updatedAt;
    private List<BridgeRuleVO> rules;
}
