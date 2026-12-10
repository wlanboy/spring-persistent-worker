package com.example.persistentworker.worker;

import java.time.Duration;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Konfiguration des Workers ({@code worker.*}).
 *
 * @param instanceId stabile Instanz-ID; leer bedeutet: Umgebungsvariable {@code HOSTNAME}, sonst Hostname
 * @param maxConcurrency wie viele Aufgaben gleichzeitig laufen
 * @param gracePeriod wie lange laufende Aufgaben beim Shutdown noch fertig werden dürfen
 * @param hardStopTimeout wie lange nach dem Interrupt auf die Aufgaben gewartet wird
 * @param confirmTimeout wie lange beim Übergeben auf die Bestätigung von RabbitMQ gewartet wird
 * @param queuePrefix Präfix der dauerhaften Übergabe-Queue, ergänzt um die Instanz-ID
 * @param lockPrefix Präfix der exklusiven Sperr-Queue, ergänzt um die Instanz-ID
 */
@Validated
@ConfigurationProperties("worker")
public record WorkerProperties(
        String instanceId,
        @DefaultValue("4") @Min(1) @Max(10_000) int maxConcurrency,
        @DefaultValue("10s") @NotNull Duration gracePeriod,
        @DefaultValue("5s") @NotNull Duration hardStopTimeout,
        @DefaultValue("10s") @NotNull Duration confirmTimeout,
        @DefaultValue("worker.tasks.") @NotBlank String queuePrefix,
        @DefaultValue("worker.lock.") @NotBlank String lockPrefix) {
}
