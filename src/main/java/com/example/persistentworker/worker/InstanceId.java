package com.example.persistentworker.worker;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.regex.Pattern;

/**
 * Stabile, eindeutige ID einer Worker-Instanz.
 * <p>
 * Die ID bestimmt den Namen der Übergabe-Queue. Nach einem Neustart holt eine Instanz nur die Aufgaben
 * zurück, die unter derselben ID abgegeben wurden. Sie muss deshalb über Neustarts hinweg gleich bleiben
 * (z. B. Pod-Name eines StatefulSets) und darf nie von zwei laufenden Instanzen gleichzeitig genutzt werden.
 * Letzteres erzwingt {@link TaskHandoverQueue} über eine exklusive Sperr-Queue.
 */
public record InstanceId(String value) {

    private static final Pattern VALID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,99}");

    public InstanceId {
        if (value == null || !VALID.matcher(value).matches()) {
            throw new IllegalArgumentException(
                    "Ungültige Instanz-ID '" + value + "': erlaubt sind 1-100 Zeichen aus [A-Za-z0-9._-]");
        }
    }

    /**
     * Ermittelt die ID: konfigurierter Wert, sonst {@code HOSTNAME}, sonst der Hostname des Rechners.
     */
    public static InstanceId resolve(String configured) {
        if (configured != null && !configured.isBlank()) {
            return new InstanceId(configured.strip());
        }
        String hostname = System.getenv("HOSTNAME");
        if (hostname != null && !hostname.isBlank()) {
            return new InstanceId(hostname.strip());
        }
        try {
            return new InstanceId(InetAddress.getLocalHost().getHostName());
        }
        catch (UnknownHostException ex) {
            throw new IllegalStateException("Hostname nicht ermittelbar, bitte worker.instance-id setzen", ex);
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
