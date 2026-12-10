package com.example.persistentworker;

import java.time.Duration;
import java.util.UUID;
import java.util.function.Predicate;

import com.example.persistentworker.worker.TaskView;

import org.springframework.web.client.RestClient;

final class TaskPolling {

    private TaskPolling() {
    }

    static TaskView await(RestClient client, UUID id, Duration timeout, Predicate<TaskView> condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskView last = null;
        while (System.nanoTime() < deadline) {
            last = client.get().uri("/api/tasks/{id}", id).retrieve().body(TaskView.class);
            if (last != null && condition.test(last)) {
                return last;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Bedingung für Aufgabe " + id + " nicht erfüllt innerhalb " + timeout + ", zuletzt: " + last);
    }
}
