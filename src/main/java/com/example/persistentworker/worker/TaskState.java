package com.example.persistentworker.worker;

public enum TaskState {

    /** Angenommen, wartet auf einen freien Platz. */
    QUEUED,

    /** Wird gerade ausgeführt. */
    RUNNING,

    /** Fertig. */
    COMPLETED,

    /** Mit Fehler abgebrochen. */
    FAILED,

    /** Beim Shutdown an RabbitMQ übergeben. */
    HANDED_OVER;

    public boolean isFinal() {
        return this == COMPLETED || this == FAILED || this == HANDED_OVER;
    }
}
