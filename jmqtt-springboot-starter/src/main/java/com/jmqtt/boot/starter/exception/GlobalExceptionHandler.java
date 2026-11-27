package com.jmqtt.boot.starter.exception;

import com.jmqtt.boot.starter.session.CurrentUser;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseBody;

@ControllerAdvice
@ResponseBody
@Slf4j
public class GlobalExceptionHandler {

    /**
     * 处理web业务异常
     */
    @ExceptionHandler(JmqttWebException.class)
    public ProblemDetail handlerJmqttWebException(JmqttWebException e) {
        log.warn("业务异常: {}", e.getMessage());
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    /**
     * 处理系统异常
     */
    @ExceptionHandler(Exception.class)
    public ProblemDetail handlerException(Exception e) {
        log.error("系统异常.", e);
        CurrentUser.remove();
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, e.getMessage());
    }

}
