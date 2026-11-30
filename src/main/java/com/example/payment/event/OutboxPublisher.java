package com.example.payment.event;

import com.example.payment.config.KafkaTopics;
import com.example.payment.domain.OutboxMessage;
import com.example.payment.service.OutboxMessageService;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/** Relays committed outbox rows to Kafka when notified, retrying only when needed. */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final OutboxMessageService outboxService;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final long retryDelayMillis;
    private final Set<UUID> publishing = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean scanRunning = new AtomicBoolean();
    private final AtomicBoolean scanRequested = new AtomicBoolean();
    private final AtomicBoolean retryScheduled = new AtomicBoolean();

    public OutboxPublisher(
            OutboxMessageService outboxService,
            KafkaTemplate<String, Object> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.outbox.retry-delay:5000}") long retryDelayMillis
    ) {
        this.outboxService = outboxService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.retryDelayMillis = retryDelayMillis;
    }

    /** Recovers unpublished events left over from a previous process run. */
    @EventListener(ApplicationReadyEvent.class)
    public void publishAfterStartup() {
        publishPending();
    }

    /** Wakes the relay after the payment and outbox transaction has committed. */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onOutboxMessageCreated(OutboxMessageCreatedEvent event) {
        publishPending();
    }

    public void publishPending() {
        scanRequested.set(true);
        if (!scanRunning.compareAndSet(false, true)) {
            return;
        }

        try {
            do {
                scanRequested.set(false);
                OutboxMessage message;
                try {
                    var pending = outboxService.findNextPending();
                    if (pending.isEmpty()) {
                        continue;
                    }
                    message = pending.get();
                } catch (RuntimeException ex) {
                    log.error("Failed to read pending outbox messages", ex);
                    scheduleRetry();
                    return;
                }

                if (!publishing.add(message.getId())) {
                    return;
                }
                publish(message);
                return;
            } while (scanRequested.get());
        } finally {
            scanRunning.set(false);
            if (scanRequested.get()) {
                publishPending();
            }
        }
    }

    private void publish(OutboxMessage message) {
        try {
            Object event = deserialize(message);
            kafkaTemplate.send(
                    KafkaTopics.PAYMENT_STATUS_EVENTS,
                    message.getAggregateId(),
                    event
            ).whenComplete((result, failure) -> {
                if (failure != null) {
                    log.error("Failed to publish outbox message id={}", message.getId(), failure);
                    publishing.remove(message.getId());
                    scheduleRetry();
                    return;
                }

                try {
                    outboxService.markPublished(message.getId());
                    log.info(
                            "Published outbox event: id={} topic={} partition={} offset={}",
                            message.getId(),
                            result.getRecordMetadata().topic(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset()
                    );
                    publishing.remove(message.getId());
                    publishPending();
                } catch (RuntimeException ex) {
                    log.error("Failed to mark outbox message published id={}", message.getId(), ex);
                    publishing.remove(message.getId());
                    scheduleRetry();
                }
            });
        } catch (JacksonException ex) {
            publishing.remove(message.getId());
            log.error("Cannot deserialize outbox message id={}", message.getId(), ex);
        } catch (RuntimeException ex) {
            publishing.remove(message.getId());
            log.error("Could not submit outbox message id={} to Kafka", message.getId(), ex);
            scheduleRetry();
        }
    }

    private void scheduleRetry() {
        if (retryScheduled.compareAndSet(false, true)) {
            CompletableFuture.delayedExecutor(retryDelayMillis, TimeUnit.MILLISECONDS).execute(() -> {
                retryScheduled.set(false);
                publishPending();
            });
        }
    }

    private Object deserialize(OutboxMessage message) throws JacksonException {
        return switch (message.getEventType()) {
            case "PaymentStatusChangedEvent" ->
                    objectMapper.readValue(message.getPayload(), PaymentStatusChangedEvent.class);
            case "PaymentDeletedEvent" ->
                    objectMapper.readValue(message.getPayload(), PaymentDeletedEvent.class);
            case "PaymentCommandRejectedEvent" ->
                    objectMapper.readValue(message.getPayload(), PaymentCommandRejectedEvent.class);
            default -> throw new IllegalStateException("Unknown outbox event type: " + message.getEventType());
        };
    }
}
