# persistent-worker

REST-Service mit asynchronem Worker (Java 25, Spring Boot 4.2). Beim Shutdown gibt der Worker offene Aufgaben
an RabbitMQ ab, beim nächsten Start holt er sie zurück und macht beim letzten Checkpoint weiter.

## API

| Methode | Pfad | Antwort |
|---------|------|---------|
| `POST` | `/api/tasks` | `202` mit `Location`, Body `{"name": "...", "steps": 20, "stepMillis": 100}` |
| `GET` | `/api/tasks/{id}` | Status der Aufgabe, `404` wenn unbekannt |
| `GET` | `/api/tasks` | alle Aufgaben dieser Instanz |
| `GET` | `/api/worker` | Instanz-ID, Annahme aktiv, Zähler je Zustand |

Während des Shutdowns antwortet `POST /api/tasks` mit `503` und `Retry-After`.

## Ablauf

- Jede Aufgabe läuft in einem eigenen virtuellen Thread, höchstens `worker.max-concurrency` gleichzeitig.
  Ein Dispatcher-Thread startet wartende Aufgaben, sobald ein Platz frei wird.
- Nach jedem Schritt merkt sich der Worker den Fortschritt (`completedSteps`).
- Der Kontext der laufenden Aufgabe (Instanz-ID, Task-ID) hängt als `ScopedValue` am Thread
  (`TaskContext.current()`).
- Shutdown, nach dem Graceful Shutdown des Webservers:
  1. Keine neuen Aufgaben mehr annehmen.
  2. Wartende Aufgaben sofort zur Übergabe vormerken.
  3. Laufende Aufgaben bekommen `worker.grace-period`, danach Interrupt. Sie werden mit dem letzten
     Checkpoint übergeben.
  4. Alle vorgemerkten Aufgaben als JSON an `worker.tasks.<instanz-id>` senden und auf die Bestätigung
     durch RabbitMQ warten.
- Beim Start sperrt der Worker noch vor dem Webserver seine Instanz-ID, leert seine Queue und übernimmt die
  Aufgaben daraus. Er bestätigt eine Nachricht erst, wenn er die Aufgabe angenommen hat.

Die Fachlogik steckt in `TaskHandler`. `SimulatedTaskHandler` schläft nur `stepMillis` je Schritt. Ein Schritt,
der beim Shutdown unterbrochen wird, läuft nach der Wiederaufnahme noch einmal. Schritte müssen also
idempotent sein und auf Interrupts reagieren.

## Instanz-ID

Die ID legt fest, welche Queue eine Instanz beim Start liest. Sie muss über Neustarts gleich bleiben.

- Der Worker nimmt `worker.instance-id` (Env `WORKER_INSTANCE_ID`), sonst `HOSTNAME`, sonst den Hostnamen.
- Die ID besteht aus 1 bis 100 Zeichen aus `[A-Za-z0-9._-]`.
- In Kubernetes gehört der Worker in ein StatefulSet (`worker-0`, `worker-1`, …). Bei einem Deployment ändert
  sich der Pod-Name bei jedem Neustart, die übergebenen Aufgaben blieben dann in der Queue des alten Namens
  liegen.
- Beim Start deklariert die Instanz die exklusive Queue `worker.lock.<instanz-id>`, die RabbitMQ an ihre
  Verbindung bindet. Läuft schon eine Instanz mit derselben ID, bricht der Start mit
  `InstanceIdInUseException` ab. Endet die Verbindung, gibt RabbitMQ die Sperre frei.

## RabbitMQ

Der Service nutzt den AMQP-1.0-Client (`spring-boot-starter-amqp-rabbitmq`) und braucht RabbitMQ 4.x.
Verbindung über `spring.amqp.rabbitmq.*`. Die Übergabe-Queue ist eine Quorum-Queue, die Nachrichten sind
persistent.

## Konfiguration

| Property | Default | Bedeutung |
|----------|---------|-----------|
| `worker.instance-id` | `HOSTNAME` | stabile Instanz-ID |
| `worker.max-concurrency` | `4` | Aufgaben gleichzeitig |
| `worker.grace-period` | `10s` | Zeit für laufende Aufgaben beim Shutdown |
| `worker.hard-stop-timeout` | `5s` | Wartezeit nach dem Interrupt |
| `worker.confirm-timeout` | `10s` | Wartezeit auf Bestätigungen von RabbitMQ, auch beim Abholen |

Der Shutdown des Workers dauert höchstens `grace-period + hard-stop-timeout + confirm-timeout`, mit den
Defaults 25 s. Dazu kommt der Graceful Shutdown des Webservers. `terminationGracePeriodSeconds` im Cluster
muss beides abdecken.

## Lokal starten und testen

```bash
./mvnw test                      # Unit- und Integrationstests, RabbitMQ per Testcontainers
./mvnw spring-boot:test-run      # App mit RabbitMQ aus Testcontainers
```

Damit übergebene Aufgaben einen Neustart von `spring-boot:test-run` überleben, muss der Container
wiederverwendet werden. Dazu in `~/.testcontainers.properties`:

```properties
testcontainers.reuse.enable=true
```

Alternativ startet `spring-boot:run` RabbitMQ über Docker Compose, wenn das Profil `compose` aktiv ist:

```bash
./mvnw spring-boot:run -Pcompose
```

Spring Boot fährt dann den Dienst aus `compose.yaml` hoch, liest den gemappten Port aus und stoppt den
Container beim Beenden der App. Die Queues liegen im Volume `rabbitmq-data` und bleiben über Neustarts
erhalten. Die Ports sind zufällig, die Management-Oberfläche findet man mit `docker compose port rabbitmq 15672`
(Login `guest`/`guest`). Ohne das Profil verbindet sich `spring-boot:run` wie bisher mit `localhost:5672`.
Aufräumen mit `docker compose down -v`.

`TaskHandoverTests` startet die App zweimal gegen denselben Container und prüft Übergabe, Wiederaufnahme ab
Checkpoint und die Ablehnung einer doppelten Instanz-ID.

## Grenzen

- Nur ein geordneter Shutdown übergibt Aufgaben. Bei `kill -9`, OOM oder Stromausfall sind die Aufgaben im
  Speicher verloren.
- Die Statusliste liegt im Speicher und wird nicht aufgeräumt. Nach einem Neustart kennt die Instanz nur die
  übernommenen Aufgaben.
- Schlägt die Bestätigung beim Übergeben fehl, protokolliert der Worker die Aufgabe als JSON mit Level
  `ERROR`, damit sie sich von Hand wieder einspielen lässt.
