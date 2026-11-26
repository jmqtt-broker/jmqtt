package com.jmqtt.boot.starter.service;

import com.baomidou.mybatisplus.spring.service.impl.ServiceImpl;
import com.jmqtt.core.mqtt.store.persist.mapper.SessionMapper;
import com.jmqtt.core.mqtt.store.persist.po.Session;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class SessionService extends ServiceImpl<SessionMapper, Session> {



}
