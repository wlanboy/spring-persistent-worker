package com.example.persistentworker.worker;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Eine Aufgabe samt Fortschritt. Dieser Datensatz wird beim Shutdown als JSON an RabbitMQ übergeben.
 *
 * @param id eindeutige ID der Aufgabe
 * @param name fachlicher Name
 * @param totalSteps Anzahl der Schritte
 * @param stepMillis Dauer eines simulierten Schritts
 * @param completedSteps erledigte Schritte (Checkpoint), hier setzt die Wiederaufnahme an
 * @param createdAt Zeitpunkt der Annahme
 * @param handoverCount wie oft die Aufgabe schon übergeben wurde
 * @param lastInstanceId Instanz, die die Aufgabe zuletzt übergeben hat, sonst {@code null}
 */
public record WorkTask(
        UUID id,
        String name,
        int totalSteps,
        long stepMillis,
        int completedSteps,
        Instant createdAt,
        int handoverCount,
        String lastInstanceId) {

    public WorkTask {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(createdAt, "createdAt");
        if (totalSteps < 1 || completedSteps < 0 || completedSteps > totalSteps || stepMillis < 0) {
            throw new IllegalArgumentException("Ungültiger Fortschritt: " + completedSteps + "/" + totalSteps);
        }
    }

    public static WorkTask create(String name, int totalSteps, long stepMillis) {
        return new WorkTask(UUID.randomUUID(), name, totalSteps, stepMillis, 0, Instant.now(), 0, null);
    }

    WorkTask withStepCompleted() {
        return new WorkTask(id, name, totalSteps, stepMillis, completedSteps + 1, createdAt, handoverCount,
                lastInstanceId);
    }

    WorkTask handedOverBy(InstanceId instance) {
        return new WorkTask(id, name, totalSteps, stepMillis, completedSteps, createdAt, handoverCount + 1,
                instance.value());
    }
}
