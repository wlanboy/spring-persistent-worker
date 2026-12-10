package com.example.persistentworker.worker;

import java.time.Instant;
import java.util.UUID;

/**
 * Sicht auf eine Aufgabe für die REST-API.
 *
 * @param resumedAtStep Schritt, bei dem diese Instanz eingestiegen ist (größer 0 nach einer Übergabe
 * mitten in der Ausführung)
 * @param recovered {@code true}, wenn die Aufgabe beim Start aus RabbitMQ übernommen wurde
 */
public record TaskView(
        UUID id,
        String name,
        TaskState state,
        int completedSteps,
        int totalSteps,
        int resumedAtStep,
        int handoverCount,
        boolean recovered,
        String instanceId,
        String error,
        Instant createdAt,
        Instant startedAt,
        Instant finishedAt) {
}
