package com.example.persistentworker;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.example.persistentworker.worker.TaskState;
import com.example.persistentworker.worker.TaskView;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class PersistentWorkerApplicationTests {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void instanceId(DynamicPropertyRegistry registry) {
        // eigene ID je Lauf, damit Reste aus einem wiederverwendeten Container nicht übernommen werden
        registry.add("worker.instance-id", () -> "smoke-" + UUID.randomUUID());
    }

    @Test
    void acceptsAndCompletesTask() throws InterruptedException {
        RestClient client = RestClient.create("http://localhost:" + port);

        ResponseEntity<TaskView> created = client.post().uri("/api/tasks")
                .body(Map.of("name", "smoke", "steps", 3, "stepMillis", 10))
                .retrieve().toEntity(TaskView.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(created.getHeaders().getLocation()).hasPath("/api/tasks/" + created.getBody().id());

        TaskView done = TaskPolling.await(client, created.getBody().id(), Duration.ofSeconds(10),
                view -> view.state() == TaskState.COMPLETED);
        assertThat(done.completedSteps()).isEqualTo(3);
        assertThat(done.recovered()).isFalse();
    }

    @Test
    void rejectsInvalidRequest() {
        RestClient client = RestClient.create("http://localhost:" + port);

        HttpStatus status = client.post().uri("/api/tasks")
                .body(Map.of("name", "", "steps", 0, "stepMillis", 10))
                .exchange((request, response) -> HttpStatus.valueOf(response.getStatusCode().value()));

        assertThat(status).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}
