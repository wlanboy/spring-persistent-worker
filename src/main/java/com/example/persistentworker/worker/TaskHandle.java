package com.example.persistentworker.worker;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Laufzeitzustand einer Aufgabe in dieser Instanz.
 * <p>
 * Zustandswechsel laufen über {@link #transition}, damit eine Aufgabe genau einmal abgeschlossen oder
 * übergeben wird, auch wenn Aufgaben-Thread und Shutdown gleichzeitig zugreifen.
 */
final class TaskHandle {

    private final AtomicReference<TaskState> state = new AtomicReference<>(TaskState.QUEUED);
    private final int resumedAtStep;
    private final boolean recovered;
    private volatile WorkTask checkpoint;
    private volatile String error;
    private volatile Instant startedAt;
    private volatile Instant finishedAt;

    TaskHandle(WorkTask task, boolean recovered) {
        this.checkpoint = task;
        this.resumedAtStep = task.completedSteps();
        this.recovered = recovered;
    }

    UUID id() {
        return checkpoint.id();
    }

    TaskState state() {
        return state.get();
    }

    WorkTask checkpoint() {
        return checkpoint;
    }

    void checkpoint(WorkTask task) {
        this.checkpoint = task;
    }

    boolean start() {
        if (state.compareAndSet(TaskState.QUEUED, TaskState.RUNNING)) {
            startedAt = Instant.now();
            return true;
        }
        return false;
    }

    boolean transition(TaskState expected, TaskState target) {
        if (state.compareAndSet(expected, target)) {
            finishedAt = Instant.now();
            return true;
        }
        return false;
    }

    void error(String error) {
        this.error = error;
    }

    TaskView view(InstanceId instanceId) {
        WorkTask task = checkpoint;
        return new TaskView(task.id(), task.name(), state.get(), task.completedSteps(), task.totalSteps(),
                resumedAtStep, task.handoverCount(), recovered, instanceId.value(), error, task.createdAt(),
                startedAt, finishedAt);
    }
}
