package com.example.persistentworker.worker;

/**
 * Der Worker nimmt keine Aufgaben an, weil er gerade herunterfährt oder noch nicht gestartet ist.
 */
public class WorkerNotAcceptingException extends IllegalStateException {

    public WorkerNotAcceptingException(InstanceId instanceId) {
        super("Worker '" + instanceId + "' nimmt derzeit keine Aufgaben an");
    }
}
