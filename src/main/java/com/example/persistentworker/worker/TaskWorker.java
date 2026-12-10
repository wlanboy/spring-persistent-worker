package com.example.persistentworker.worker;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Asynchroner Worker auf Basis virtueller Threads.
 * <p>
 * Ablauf:
 * <ol>
 * <li>Start: Instanz-ID sperren, übergebene Aufgaben aus RabbitMQ holen, Dispatcher starten. Das passiert
 * vor dem Start des Webservers (niedrigere Phase), die zurückgeholten Aufgaben stehen also vorn.</li>
 * <li>Betrieb: {@link #submit} legt Aufgaben in die Warteschlange. Ein Dispatcher-Thread startet für jede
 * Aufgabe einen virtuellen Thread, sobald einer der {@code max-concurrency} Plätze frei ist.</li>
 * <li>Shutdown (nach dem Graceful Shutdown des Webservers): keine neuen Aufgaben mehr, wartende Aufgaben
 * gehen sofort in die Übergabe. Laufende Aufgaben haben {@code grace-period} Zeit, danach werden sie
 * unterbrochen und mit dem letzten Checkpoint übergeben. Zum Schluss gehen alle gesammelten Aufgaben in
 * einem Schwung an RabbitMQ.</li>
 * </ol>
 */
@Component
public class TaskWorker implements SmartLifecycle {

    /** Stoppt nach dem Webserver (dessen Phasen liegen bei {@code DEFAULT_PHASE - 1024/-2048}). */
    static final int PHASE = SmartLifecycle.DEFAULT_PHASE - 4096;

    private static final Logger log = LoggerFactory.getLogger(TaskWorker.class);

    private final WorkerProperties properties;
    private final InstanceId instanceId;
    private final TaskHandler handler;
    private final TaskHandoverQueue handoverQueue;

    private final Object lifecycleMonitor = new Object();
    private final Map<UUID, TaskHandle> tasks = new ConcurrentHashMap<>();
    private final BlockingDeque<TaskHandle> pending = new LinkedBlockingDeque<>();
    private final Collection<WorkTask> handover = new ConcurrentLinkedQueue<>();

    private volatile boolean running;
    private Semaphore permits;
    private ExecutorService executor;
    private Thread dispatcher;

    TaskWorker(WorkerProperties properties, InstanceId instanceId, TaskHandler handler,
            TaskHandoverQueue handoverQueue) {
        this.properties = properties;
        this.instanceId = instanceId;
        this.handler = handler;
        this.handoverQueue = handoverQueue;
    }

    // --- öffentliche API ---------------------------------------------------------------------------

    public TaskView submit(WorkTask task) {
        return enqueue(task, false).view(instanceId);
    }

    public Optional<TaskView> find(UUID id) {
        return Optional.ofNullable(tasks.get(id)).map(handle -> handle.view(instanceId));
    }

    public List<TaskView> list() {
        return tasks.values().stream()
                .map(handle -> handle.view(instanceId))
                .sorted(Comparator.comparing(TaskView::createdAt))
                .toList();
    }

    public WorkerInfo info() {
        Map<TaskState, Long> counts = new EnumMap<>(TaskState.class);
        for (TaskState state : TaskState.values()) {
            counts.put(state, 0L);
        }
        tasks.values().forEach(handle -> counts.merge(handle.state(), 1L, Long::sum));
        return new WorkerInfo(instanceId.value(), running, properties.maxConcurrency(), handoverQueue.queueName(),
                counts);
    }

    public record WorkerInfo(String instanceId, boolean accepting, int maxConcurrency, String handoverQueue,
            Map<TaskState, Long> tasks) {
    }

    // --- Lifecycle ---------------------------------------------------------------------------------

    @Override
    public void start() {
        synchronized (lifecycleMonitor) {
            if (running) {
                return;
            }
            handoverQueue.claim();
            permits = new Semaphore(properties.maxConcurrency());
            executor = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("task-" + instanceId + "-", 0).factory());
            running = true;
        }
        try {
            int recovered = handoverQueue.drain(task -> enqueue(task, true), properties.confirmTimeout());
            log.info("Worker '{}' gestartet: {} Aufgaben aus RabbitMQ übernommen, max. {} parallel", instanceId,
                    recovered, properties.maxConcurrency());
        }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Start unterbrochen", ex);
        }
        dispatcher = Thread.ofVirtual().name("dispatcher-" + instanceId).start(this::dispatch);
    }

    @Override
    public void stop() {
        synchronized (lifecycleMonitor) {
            if (!running) {
                return;
            }
            running = false;
        }
        log.info("Worker '{}' fährt herunter: {} wartend, {} laufend", instanceId, pending.size(),
                count(TaskState.RUNNING));
        boolean interrupted = false;
        try {
            stopDispatcher();
            handOverPending();
            awaitRunningTasks();
        }
        catch (InterruptedException ex) {
            interrupted = true;
            handOverPending();
            executor.shutdownNow();
            handOverStillRunning();
        }
        finally {
            List<WorkTask> batch = new ArrayList<>(handover);
            handover.clear();
            int confirmed = handoverQueue.publish(batch);
            log.info("Worker '{}' gestoppt: {} von {} Aufgaben an {} übergeben", instanceId, confirmed, batch.size(),
                    handoverQueue.queueName());
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    // --- intern ------------------------------------------------------------------------------------

    private TaskHandle enqueue(WorkTask task, boolean recovered) {
        synchronized (lifecycleMonitor) {
            if (!running) {
                throw new WorkerNotAcceptingException(instanceId);
            }
            TaskHandle existing = tasks.get(task.id());
            if (existing != null && !existing.state().isFinal()) {
                log.warn("Aufgabe {} ist bereits angenommen, Duplikat wird ignoriert", task.id());
                return existing;
            }
            TaskHandle handle = new TaskHandle(task, recovered);
            tasks.put(task.id(), handle);
            pending.addLast(handle);
            return handle;
        }
    }

    /** Startet wartende Aufgaben, sobald ein Platz frei ist. Läuft, bis er unterbrochen wird. */
    private void dispatch() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                permits.acquire();
            }
            catch (InterruptedException ex) {
                return;
            }
            TaskHandle handle;
            try {
                handle = pending.takeFirst();
            }
            catch (InterruptedException ex) {
                permits.release();
                return;
            }
            executor.execute(() -> {
                try {
                    ScopedValue.where(TaskContext.CURRENT, new TaskContext(instanceId, handle.id()))
                            .run(() -> execute(handle));
                }
                finally {
                    permits.release();
                }
            });
        }
    }

    private void execute(TaskHandle handle) {
        if (!handle.start()) {
            return;
        }
        WorkTask task = handle.checkpoint();
        try {
            for (int step = task.completedSteps(); step < task.totalSteps(); step++) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException();
                }
                handler.executeStep(task, step);
                task = task.withStepCompleted();
                handle.checkpoint(task);
            }
            if (!handle.transition(TaskState.RUNNING, TaskState.COMPLETED)) {
                log.warn("Aufgabe {} wurde fertig, war aber schon übergeben und läuft womöglich doppelt", task.id());
                return;
            }
            log.info("Aufgabe {} '{}' fertig ({} Schritte)", task.id(), task.name(), task.totalSteps());
        }
        catch (InterruptedException ex) {
            handOver(handle, TaskState.RUNNING);
        }
        catch (RuntimeException ex) {
            handle.error(ex.toString());
            if (handle.transition(TaskState.RUNNING, TaskState.FAILED)) {
                log.error("Aufgabe {} '{}' fehlgeschlagen", task.id(), task.name(), ex);
            }
        }
    }

    private void handOver(TaskHandle handle, TaskState expected) {
        if (handle.transition(expected, TaskState.HANDED_OVER)) {
            WorkTask checkpoint = handle.checkpoint();
            handover.add(checkpoint.handedOverBy(instanceId));
            log.info("Aufgabe {} zur Übergabe vorgemerkt (Schritt {}/{})", checkpoint.id(),
                    checkpoint.completedSteps(), checkpoint.totalSteps());
        }
    }

    private void stopDispatcher() throws InterruptedException {
        dispatcher.interrupt();
        dispatcher.join();
    }

    private void handOverPending() {
        List<TaskHandle> waiting = new ArrayList<>();
        pending.drainTo(waiting);
        waiting.forEach(handle -> handOver(handle, TaskState.QUEUED));
    }

    private void awaitRunningTasks() throws InterruptedException {
        executor.shutdown();
        if (awaitTermination(properties.gracePeriod())) {
            return;
        }
        log.info("Grace-Period von {} abgelaufen, unterbreche {} laufende Aufgaben", properties.gracePeriod(),
                count(TaskState.RUNNING));
        executor.shutdownNow();
        if (!awaitTermination(properties.hardStopTimeout())) {
            handOverStillRunning();
        }
    }

    /**
     * Übergibt alles, was noch nicht abgeschlossen ist, mit dem letzten Checkpoint: Aufgaben, die auf den
     * Interrupt nicht reagieren, und solche, deren Thread noch gar nicht losgelaufen ist.
     */
    private void handOverStillRunning() {
        tasks.values().forEach(handle -> {
            TaskState state = handle.state();
            if (!state.isFinal()) {
                log.warn("Aufgabe {} ({}) nicht rechtzeitig beendet, übergebe letzten Checkpoint", handle.id(), state);
                handOver(handle, state);
            }
        });
    }

    private boolean awaitTermination(Duration timeout) throws InterruptedException {
        return executor.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    private long count(TaskState state) {
        return tasks.values().stream().filter(handle -> handle.state() == state).count();
    }
}
