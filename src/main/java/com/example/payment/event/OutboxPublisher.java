package com.example.payment.event;

import com.example.payment.config.KafkaTopics;
import com.example.payment.domain.OutboxMessage;
import com.example.payment.service.OutboxMessageService;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/** Relays committed outbox rows to Kafka and marks them published after broker acknowledgment. */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final OutboxMessageService outboxService;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final Set<UUID> publishing = ConcurrentHashMap.newKeySet();

    public OutboxPublisher(
            OutboxMessageService outboxService,
            KafkaTemplate<String, Object> kafkaTemplate,
            ObjectMapper objectMapper
    ) {
        this.outboxService = outboxService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedDelayString = "${app.outbox.publish-interval:1000}")
    public void publishPending() {
        for (OutboxMessage message : outboxService.findPending()) {
            if (!publishing.add(message.getId())) {
                continue;
            }
            try {
                Object event = deserialize(message);
                kafkaTemplate.send(
                        KafkaTopics.PAYMENT_STATUS_EVENTS,
                        message.getAggregateId(),
                        event
                ).whenComplete((result, failure) -> {
                    try {
                        if (failure != null) {
                            log.error("Failed to publish outbox message id={}", message.getId(), failure);
                            return;
                        }
                        outboxService.markPublished(message.getId());
                        log.info(
                                "Published outbox event: id={} topic={} partition={} offset={}",
                                message.getId(),
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset()
                        );
                    } catch (RuntimeException ex) {
                        log.error("Failed to mark outbox message published id={}", message.getId(), ex);
                    } finally {
                        publishing.remove(message.getId());
                    }
                });
            } catch (JacksonException ex) {
                publishing.remove(message.getId());
                log.error("Cannot deserialize outbox message id={}", message.getId(), ex);
            } catch (RuntimeException ex) {
                publishing.remove(message.getId());
                throw ex;
            }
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
