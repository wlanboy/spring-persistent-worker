package com.example.persistentworker.worker;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import com.rabbitmq.client.amqp.AmqpException;
import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Management;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbitmq.client.AmqpConnectionFactory;
import org.springframework.amqp.rabbitmq.client.RabbitAmqpTemplate;
import org.springframework.stereotype.Component;

/**
 * Übergabe-Queue einer Worker-Instanz in RabbitMQ (AMQP 1.0 Client).
 * <ul>
 * <li>{@code worker.tasks.<id>}: Quorum-Queue, nimmt beim Shutdown die offenen Aufgaben auf.</li>
 * <li>{@code worker.lock.<id>}: exklusive Queue. RabbitMQ bindet sie an die Verbindung dieser Instanz.
 * Eine zweite Instanz mit derselben ID kann sie nicht deklarieren und bricht den Start ab. Schließt die
 * Verbindung (Shutdown, Absturz), löscht RabbitMQ die Sperre.</li>
 * </ul>
 */
@Component
public class TaskHandoverQueue {

    private static final Logger log = LoggerFactory.getLogger(TaskHandoverQueue.class);

    static final String HEADER_HANDED_OVER_BY = "x-handed-over-by";

    private final AmqpConnectionFactory connectionFactory;
    private final RabbitAmqpTemplate template;
    private final JsonMapper jsonMapper;
    private final InstanceId instanceId;
    private final Duration confirmTimeout;
    private final String queueName;
    private final String lockName;

    TaskHandoverQueue(AmqpConnectionFactory connectionFactory, RabbitAmqpTemplate template, JsonMapper jsonMapper,
            InstanceId instanceId, WorkerProperties properties) {
        this.connectionFactory = connectionFactory;
        this.template = template;
        this.jsonMapper = jsonMapper;
        this.instanceId = instanceId;
        this.confirmTimeout = properties.confirmTimeout();
        this.queueName = properties.queuePrefix() + instanceId.value();
        this.lockName = properties.lockPrefix() + instanceId.value();
    }

    public String queueName() {
        return queueName;
    }

    /**
     * Sperrt die Instanz-ID und legt die Übergabe-Queue an.
     *
     * @throws InstanceIdInUseException wenn eine andere Instanz mit derselben ID läuft
     */
    void claim() {
        Management management = connection().management();
        try {
            management.queue(lockName).exclusive(true).autoDelete(true).classic().queue().declare();
        }
        catch (AmqpException ex) {
            if (lockedByOtherConnection(management)) {
                throw new InstanceIdInUseException(instanceId, ex);
            }
            throw ex;
        }
        management.queue(queueName).quorum().queue().declare();
        log.info("Instanz-ID '{}' gesperrt ({}), Übergabe-Queue {}", instanceId, lockName, queueName);
    }

    private boolean lockedByOtherConnection(Management management) {
        try {
            return management.queueInfo(lockName).exclusive();
        }
        catch (AmqpException ex) {
            return false;
        }
    }

    /**
     * Holt alle übergebenen Aufgaben ab und reicht sie an {@code sink}. Eine Nachricht wird erst bestätigt,
     * wenn {@code sink} sie angenommen hat. Wirft {@code sink}, bleibt die Nachricht in der Queue.
     *
     * @return Anzahl der übernommenen Aufgaben
     */
    int drain(Consumer<WorkTask> sink, Duration timeout) throws InterruptedException {
        Connection connection = connection();
        long expected = connection.management().queueInfo(queueName).messageCount();
        if (expected == 0) {
            return 0;
        }
        var processed = new CountDownLatch(Math.toIntExact(expected));
        var accepted = new AtomicInteger();
        var consumer = connection.consumerBuilder()
                .queue(queueName)
                .initialCredits(Math.toIntExact(Math.min(expected, 100)))
                .messageHandler((ctx, message) -> {
                    try {
                        WorkTask task = jsonMapper.readValue(message.body(), WorkTask.class);
                        sink.accept(task);
                        ctx.accept();
                        accepted.incrementAndGet();
                    }
                    catch (JacksonException ex) {
                        log.error("Unlesbare Aufgabe in {} wird verworfen: {}", queueName, new String(message.body()), ex);
                        ctx.discard();
                    }
                    catch (RuntimeException ex) {
                        log.error("Aufgabe aus {} nicht übernommen, sie bleibt in der Queue", queueName, ex);
                        ctx.requeue();
                    }
                    finally {
                        processed.countDown();
                    }
                })
                .build();
        try {
            if (!processed.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("Nur {} von {} Aufgaben aus {} innerhalb von {} abgeholt", accepted.get(), expected,
                        queueName, timeout);
            }
        }
        finally {
            consumer.close();
        }
        return accepted.get();
    }

    /**
     * Übergibt Aufgaben an die Queue dieser Instanz und wartet auf die Bestätigung durch RabbitMQ.
     *
     * @return Anzahl der bestätigten Aufgaben
     */
    int publish(List<WorkTask> tasks) {
        if (tasks.isEmpty()) {
            return 0;
        }
        List<CompletableFuture<Boolean>> confirms = tasks.stream()
                .map(task -> template.send(queueName, toMessage(task)))
                .toList();
        int confirmed = 0;
        long deadline = System.nanoTime() + confirmTimeout.toNanos();
        for (int i = 0; i < tasks.size(); i++) {
            WorkTask task = tasks.get(i);
            try {
                long remaining = Math.max(0, deadline - System.nanoTime());
                if (Boolean.TRUE.equals(confirms.get(i).get(remaining, TimeUnit.NANOSECONDS))) {
                    confirmed++;
                    continue;
                }
                log.error("RabbitMQ hat Aufgabe {} nicht angenommen: {}", task.id(), toJson(task));
            }
            catch (ExecutionException | TimeoutException ex) {
                log.error("Übergabe von Aufgabe {} fehlgeschlagen: {}", task.id(), toJson(task), ex);
            }
            catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                log.error("Übergabe von Aufgabe {} unterbrochen: {}", task.id(), toJson(task), ex);
            }
        }
        return confirmed;
    }

    private Message toMessage(WorkTask task) {
        return MessageBuilder.withBody(jsonMapper.writeValueAsBytes(task))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .setMessageId(task.id().toString())
                .setHeader(HEADER_HANDED_OVER_BY, instanceId.value())
                .build();
    }

    private String toJson(WorkTask task) {
        return jsonMapper.writeValueAsString(task);
    }

    private Connection connection() {
        return connectionFactory.getConnection();
    }
}
