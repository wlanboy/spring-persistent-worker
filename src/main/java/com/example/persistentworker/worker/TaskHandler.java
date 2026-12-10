package com.example.persistentworker.worker;

/**
 * Fachliche Logik einer Aufgabe, Schritt für Schritt.
 * <p>
 * Nach jedem Schritt merkt sich der Worker den Fortschritt. Wird eine Aufgabe beim Shutdown mitten in
 * einem Schritt unterbrochen, läuft dieser Schritt nach der Wiederaufnahme noch einmal. Schritte müssen
 * deshalb idempotent sein und auf {@link Thread#interrupt()} reagieren.
 */
@FunctionalInterface
public interface TaskHandler {

    /**
     * Führt Schritt {@code step} (0-basiert) aus.
     */
    void executeStep(WorkTask task, int step) throws InterruptedException;
}
