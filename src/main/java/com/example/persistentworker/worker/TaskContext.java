package com.example.persistentworker.worker;

import java.util.UUID;

/**
 * Kontext der gerade ausgeführten Aufgabe. Er wird per {@link ScopedValue} an den virtuellen Thread der
 * Aufgabe gebunden und ist in {@link TaskHandler}-Implementierungen über {@link #current()} lesbar, ohne
 * ihn durch alle Methoden zu reichen.
 */
public record TaskContext(InstanceId instanceId, UUID taskId) {

    static final ScopedValue<TaskContext> CURRENT = ScopedValue.newInstance();

    /**
     * @throws java.util.NoSuchElementException wenn der Aufruf nicht innerhalb einer Aufgabe erfolgt
     */
    public static TaskContext current() {
        return CURRENT.get();
    }
}
