package com.example.payment.event;

import com.example.payment.config.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
public class PaymentEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);

    private final KafkaTemplate<String, PaymentStatusChangedEvent> kafkaTemplate;

    /** Creates the listener with the Kafka template used to publish status events. */
    public PaymentEventListener(KafkaTemplate<String, PaymentStatusChangedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /** Publishes status changes to Kafka after their database transaction commits. */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onStatusChanged(PaymentStatusChangedEvent event) {
        String key = event.paymentId().toString();
        kafkaTemplate.send(KafkaTopics.PAYMENT_STATUS_EVENTS, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish event for paymentId={}", key, ex);
                    } else {
                        log.info(
                                "Published to Kafka: topic={} partition={} offset={} transition={}->{}",
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset(),
                                event.previousStatus(),
                                event.newStatus()
                        );
                    }
                });
    }
}
