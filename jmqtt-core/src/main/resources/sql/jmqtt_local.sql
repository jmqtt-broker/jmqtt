SET NAMES utf8mb4;
SET FOREIGN_KEY_CHECKS = 0;

-- ----------------------------
-- Table structure for jmqtt_offline_message
-- ----------------------------
-- DROP TABLE `jmqtt_offline_message`;
CREATE TABLE IF NOT EXISTS `jmqtt_offline_message`
(
    `id`                  bigint(20)  NOT NULL,
    `client_id`           varchar(64) NOT NULL COMMENT '客户端id',
    `content`             text        NOT NULL COMMENT '消息体',
    `subscription_option` text        NULL     COMMENT '订阅选项(JSON): subscriptionIdentifier、retainAsPublished 等',
    `gmt_create`          bigint(20)  NOT NULL COMMENT '创建时间',
    PRIMARY KEY (`id`),
    KEY `client_id_offline` (`client_id`),
    KEY `idx_gmt_create` (`gmt_create`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4 COMMENT ='离线消息表';

-- ----------------------------
-- Table structure for jmqtt_retain_message
-- ----------------------------
-- DROP TABLE `jmqtt_retain_message`;
CREATE TABLE IF NOT EXISTS `jmqtt_retain_message`
(
    `topic`   varchar(200) NOT NULL COMMENT '所属topic，主键',
    `content` text         NOT NULL COMMENT '消息体',
    PRIMARY KEY (`topic`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4 COMMENT ='保留消息表';

-- ----------------------------
-- Table structure for jmqtt_session
-- ----------------------------
-- DROP TABLE `jmqtt_session`;
CREATE TABLE IF NOT EXISTS `jmqtt_session`
(
    `client_id`    varchar(64)  NOT NULL COMMENT '客户端id',
    `broker_id`    varchar(100) NOT NULL COMMENT 'brokerId',
    `state`        varchar(20)  NOT NULL COMMENT '状态：ONLINE,OFFLINE两种',
    `online_time`  bigint(20)   DEFAULT NULL COMMENT '上线时间',
    `offline_time` bigint(20)   DEFAULT NULL COMMENT 'OFFLINE状态时对应的离线时间戳（只有cleanStart为0时候离线才有该数据）',
    `property`     varchar(500) DEFAULT NULL COMMENT 'mqtt5 client连接属性',
    `version`      int          DEFAULT NULL COMMENT 'mqtt客户端版本',
    `address`      varchar(50)  DEFAULT NULL COMMENT '客户端地址',
    `clean_start`  tinyint      DEFAULT NULL COMMENT '断开后是否清空会话',
    `keepalive`    int          DEFAULT NULL COMMENT '心跳周期',
    PRIMARY KEY (`client_id`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4 COMMENT ='客户端会话状态';

-- ----------------------------
-- Table structure for jmqtt_subscription
-- ----------------------------
-- DROP TABLE `jmqtt_subscription`;
CREATE TABLE IF NOT EXISTS `jmqtt_subscription`
(
    `id`        bigint(20)   NOT NULL COMMENT '主键',
    `broker_id` varchar(100)  NOT NULL COMMENT 'brokerId',
    `client_id` varchar(100)  NOT NULL COMMENT '客户端id',
    `topic`     varchar(128) NOT NULL COMMENT '订阅的topic',
    `qos`       tinyint(4)   NOT NULL COMMENT '对应的qos',
    `property`  varchar(1000) DEFAULT NULL COMMENT 'mqtt5 client订阅属性',
    `sub_res`   boolean   COMMENT '订阅结果, true新订阅，false订阅已存在，重复订阅',
    `opt`       varchar(100) DEFAULT NULL COMMENT '订阅选项',
    PRIMARY KEY (`id`),
    UNIQUE KEY `sub_client_id_topic` (`client_id`, `topic`) USING BTREE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4 COMMENT ='客户端订阅关系';

-- ----------------------------
-- Table structure for jmqtt_will_message
-- ----------------------------
-- DROP TABLE `jmqtt_will_message`;
CREATE TABLE IF NOT EXISTS `jmqtt_will_message`
(
    `client_id`  varchar(64) NOT NULL COMMENT '客户端id',
    `content`    text        NOT NULL COMMENT '消息体',
    `gmt_create` bigint(20)  NOT NULL COMMENT '创建时间',
    PRIMARY KEY (`client_id`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4 COMMENT ='遗嘱消息表';

-- DROP TABLE `jmqtt_broker`;
CREATE TABLE IF NOT EXISTS `jmqtt_broker`
(
    `broker_id`    varchar(100) NOT NULL COMMENT 'broker唯一标识',
    `ip`           varchar(20)  NOT NULL COMMENT 'ip地址',
    `tcp_port`     int          NOT NULL COMMENT 'tcp端口',
    `tcp_port_ssl` int          NOT NULL COMMENT 'tcp ssl端口',
    `ws_port`      int          NOT NULL COMMENT 'websocket端口',
    `ws_port_ssl`  int          NOT NULL COMMENT 'websocket ssl端口',
    `status`       tinyint      NULL COMMENT '是否在线',
    `online_at`    bigint(20)   NULL COMMENT '上线时间',
    `offline_at`   bigint(20)   NULL COMMENT '离线时间',
    PRIMARY KEY (`broker_id`)
);

-- DROP TABLE `schedule_task`;
CREATE TABLE IF NOT EXISTS `schedule_task`
(
    `timer_id`  varchar(64) NOT NULL COMMENT 'timerId，与任务类型组合唯一',
    `type`      varchar(20) NOT NULL COMMENT '任务类型，如session过期任务',
    `expire_at` bigint      NOT NULL COMMENT '过期时间点（时间戳）',
    `expire`    bigint      NOT NULL COMMENT '有效时间（秒）',
    `data`      text DEFAULT NULL COMMENT '关联数据',
    `cycle`     tinyint     NOT NULL COMMENT '是否为周期任务，1循环任务，0一次性延时任务',
    `exec`      tinyint     NOT NULL COMMENT 'reload后，如果过期了，是否需要执行',
    PRIMARY KEY (`timer_id`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_general_ci;

-- ----------------------------
-- Table structure for jmqtt_user
-- ----------------------------
-- DROP TABLE `jmqtt_user`;
CREATE TABLE IF NOT EXISTS `jmqtt_user`
(
    `id`                   bigint(20)   NOT NULL,
    `username`             varchar(128) NOT NULL COMMENT '用户名，唯一',
    `password_hash_sha1`   blob         NOT NULL COMMENT 'SCRAM-SHA-1 saltedPassword (PBKDF2WithHmacSHA1)',
    `password_hash_sha256` blob         NOT NULL COMMENT 'SCRAM-SHA-256 saltedPassword (PBKDF2WithHmacSHA256)',
    `password_hash_sha512` blob         NOT NULL COMMENT 'SCRAM-SHA-512 saltedPassword (PBKDF2WithHmacSHA512)',
    `salt`                 blob         NOT NULL COMMENT 'PBKDF2 salt',
    `iterations`           int          NOT NULL DEFAULT 4096 COMMENT 'PBKDF2 迭代次数',
    `enabled`              tinyint(1)   NOT NULL DEFAULT 1 COMMENT '是否启用',
    `remark`               varchar(256)          DEFAULT NULL COMMENT '备注',
    `create_time`          bigint(20)   NOT NULL COMMENT '创建时间',
    `update_time`          bigint(20)   NOT NULL COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_user_username` (`username`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4 COMMENT ='MQTT用户表';
