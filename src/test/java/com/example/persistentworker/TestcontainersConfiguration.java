package com.example.persistentworker;

import org.testcontainers.rabbitmq.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;

@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

    public static final DockerImageName RABBITMQ_IMAGE = DockerImageName.parse("rabbitmq:4-management");

    /**
     * {@code withReuse(true)} hält den Container über Neustarts der App am Leben, damit die übergebenen
     * Aufgaben beim nächsten {@code ./mvnw spring-boot:test-run} noch da sind. Wirkt nur mit
     * {@code testcontainers.reuse.enable=true} in {@code ~/.testcontainers.properties}.
     */
    @Bean
    @ServiceConnection
    RabbitMQContainer rabbitMQContainer() {
        RabbitMQContainer container = new RabbitMQContainer(RABBITMQ_IMAGE);
        container.withReuse(true);
        return container;
    }
}
