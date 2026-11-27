package com.jmqtt.boot.starter.session;

import com.jmqtt.boot.starter.session.store.WebSessionCache;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
@RequiredArgsConstructor
public class JmqttWebMvcConfig implements WebMvcConfigurer {

    private final WebSessionCache webSessionCache;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new UserInterceptor(webSessionCache))
                .addPathPatterns("/jmqtt-api/**")
                .excludePathPatterns("/static/**");
    }

}
