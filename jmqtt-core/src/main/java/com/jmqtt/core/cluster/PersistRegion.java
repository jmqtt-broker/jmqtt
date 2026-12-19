package com.jmqtt.core.cluster;

import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public enum PersistRegion {

    /** 热数据区 */
    HOT("jmqtt-hot"),
    /** 温数据区 */
    WARM("jmqtt-warm"),
    /** 冷数据区 */
    COLD("jmqtt-cold"),
    /** 临时数据区 */
    VOLATILE("jmqtt-volatile");

    private final String name;

}
