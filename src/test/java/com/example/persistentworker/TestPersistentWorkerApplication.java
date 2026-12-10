package com.example.persistentworker;

import org.springframework.boot.SpringApplication;

/**
 * Lokaler Start mit RabbitMQ aus Testcontainers: {@code ./mvnw spring-boot:test-run}.
 */
public class TestPersistentWorkerApplication {

    public static void main(String[] args) {
        SpringApplication.from(PersistentWorkerApplication::main).with(TestcontainersConfiguration.class).run(args);
    }
}
