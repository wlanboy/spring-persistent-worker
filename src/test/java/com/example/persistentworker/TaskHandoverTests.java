package com.example.persistentworker;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import com.example.persistentworker.worker.InstanceIdInUseException;
import com.example.persistentworker.worker.TaskState;
import com.example.persistentworker.worker.TaskView;

import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.web.client.RestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Startet die App zweimal hintereinander gegen denselben RabbitMQ: Die erste Instanz übergibt beim
 * Shutdown, die zweite mit derselben Instanz-ID holt die Aufgaben zurück und macht weiter.
 */
@Testcontainers
class TaskHandoverTests {

    @Container
    static final RabbitMQContainer RABBIT = new RabbitMQContainer(TestcontainersConfiguration.RABBITMQ_IMAGE);

    @Test
    void handsOverOnShutdownAndResumesOnStartup() throws InterruptedException {
        String instanceId = "it-" + UUID.randomUUID();
        List<UUID> ids = new ArrayList<>();

        try (var first = start(instanceId)) {
            RestClient client = client(first);
            for (int i = 0; i < 3; i++) {
                ids.add(submit(client, "task-" + i, 20, 100));
            }
            TaskPolling.await(client, ids.getFirst(), Duration.ofSeconds(10),
                    view -> view.state() == TaskState.RUNNING && view.completedSteps() >= 3);
        }

        try (var second = start(instanceId)) {
            RestClient client = client(second);

            TaskView resumed = TaskPolling.await(client, ids.getFirst(), Duration.ofSeconds(30),
                    view -> view.state() == TaskState.COMPLETED);
            assertThat(resumed.recovered()).isTrue();
            assertThat(resumed.handoverCount()).isEqualTo(1);
            assertThat(resumed.resumedAtStep()).isBetween(3, 19);
            assertThat(resumed.completedSteps()).isEqualTo(20);

            for (UUID id : ids.subList(1, 3)) {
                TaskView view = TaskPolling.await(client, id, Duration.ofSeconds(30),
                        v -> v.state() == TaskState.COMPLETED);
                assertThat(view.recovered()).isTrue();
                assertThat(view.resumedAtStep()).isZero();
                assertThat(view.handoverCount()).isEqualTo(1);
            }
        }
    }

    @Test
    void refusesSecondInstanceWithSameId() {
        String instanceId = "dup-" + UUID.randomUUID();
        try (var first = start(instanceId)) {
            Throwable thrown = catchThrowable(() -> start(instanceId).close());

            assertThat(Stream.iterate(thrown, Objects::nonNull, Throwable::getCause))
                    .anyMatch(InstanceIdInUseException.class::isInstance);
            assertThat(first.isRunning()).isTrue();
        }

        // nach dem Shutdown der ersten Instanz ist die ID wieder frei
        start(instanceId).close();
    }

    private static ConfigurableApplicationContext start(String instanceId) {
        // Kommandozeilen-Argumente, weil builder.properties(...) nur Defaults setzt und application.properties gewinnt
        return new SpringApplicationBuilder(PersistentWorkerApplication.class).run(
                "--server.port=0",
                "--spring.amqp.rabbitmq.host=" + RABBIT.getHost(),
                "--spring.amqp.rabbitmq.port=" + RABBIT.getAmqpPort(),
                "--spring.amqp.rabbitmq.username=" + RABBIT.getAdminUsername(),
                "--spring.amqp.rabbitmq.password=" + RABBIT.getAdminPassword(),
                "--worker.instance-id=" + instanceId,
                "--worker.max-concurrency=1",
                "--worker.grace-period=200ms",
                "--worker.hard-stop-timeout=2s");
    }

    private static RestClient client(ConfigurableApplicationContext context) {
        int port = context.getEnvironment().getRequiredProperty("local.server.port", Integer.class);
        return RestClient.create("http://localhost:" + port);
    }

    private static UUID submit(RestClient client, String name, int steps, long stepMillis) {
        TaskView view = client.post().uri("/api/tasks")
                .body(Map.of("name", name, "steps", steps, "stepMillis", stepMillis))
                .retrieve().body(TaskView.class);
        return Objects.requireNonNull(view).id();
    }
}
