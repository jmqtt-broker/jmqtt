package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;

/** 桥接器创建/编辑表单 */
@Getter
@Setter
public class BridgeForm {

    private String name;
    private String type;
    private Boolean enabled;
    private Map<String, String> config = new HashMap<>();
}
