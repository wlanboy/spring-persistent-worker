package com.example.persistentworker.api;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import com.example.persistentworker.worker.TaskView;
import com.example.persistentworker.worker.TaskWorker;
import com.example.persistentworker.worker.WorkTask;
import com.example.persistentworker.worker.WorkerNotAcceptingException;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
class TaskController {

    private static final Duration RETRY_AFTER = Duration.ofSeconds(5);

    private final TaskWorker worker;

    TaskController(TaskWorker worker) {
        this.worker = worker;
    }

    record SubmitTaskRequest(
            @NotBlank @Size(max = 200) String name,
            @Min(1) @Max(10_000) int steps,
            @Min(0) @Max(60_000) long stepMillis) {
    }

    @PostMapping("/tasks")
    ResponseEntity<TaskView> submit(@Valid @RequestBody SubmitTaskRequest request) {
        TaskView view = worker.submit(WorkTask.create(request.name(), request.steps(), request.stepMillis()));
        return ResponseEntity.accepted().location(URI.create("/api/tasks/" + view.id())).body(view);
    }

    @GetMapping("/tasks/{id}")
    ResponseEntity<TaskView> get(@PathVariable UUID id) {
        return ResponseEntity.of(worker.find(id));
    }

    @GetMapping("/tasks")
    List<TaskView> list() {
        return worker.list();
    }

    @GetMapping("/worker")
    TaskWorker.WorkerInfo info() {
        return worker.info();
    }

    @ExceptionHandler(WorkerNotAcceptingException.class)
    ResponseEntity<ProblemDetail> notAccepting(WorkerNotAcceptingException ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, String.valueOf(RETRY_AFTER.toSeconds()))
                .body(ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage()));
    }
}
