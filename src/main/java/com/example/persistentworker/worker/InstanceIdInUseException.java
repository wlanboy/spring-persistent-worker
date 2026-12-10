package com.example.persistentworker.worker;

/**
 * Eine andere laufende Instanz nutzt bereits dieselbe Instanz-ID.
 */
public class InstanceIdInUseException extends IllegalStateException {

    public InstanceIdInUseException(InstanceId instanceId, Throwable cause) {
        super("Instanz-ID '" + instanceId + "' wird bereits von einer anderen laufenden Instanz verwendet", cause);
    }
}
