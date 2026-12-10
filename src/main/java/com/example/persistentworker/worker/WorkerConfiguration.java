package com.example.persistentworker.worker;

import org.slf4j.LoggerFactory;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(WorkerProperties.class)
class WorkerConfiguration {

    @Bean
    InstanceId instanceId(WorkerProperties properties) {
        InstanceId id = InstanceId.resolve(properties.instanceId());
        LoggerFactory.getLogger(WorkerConfiguration.class).info("Instanz-ID: {}", id);
        return id;
    }
}
