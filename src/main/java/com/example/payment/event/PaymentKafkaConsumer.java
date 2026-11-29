package com.example.payment.event;

import com.example.payment.config.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class PaymentKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentKafkaConsumer.class);

    /** Logs a payment status event received from the Kafka topic. */
    @KafkaListener(topics = KafkaTopics.PAYMENT_STATUS_EVENTS, groupId = "payment-notification-group")
    public void consume(
            PaymentStatusChangedEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        log.info(
                "Consumed from Kafka [partition={}, offset={}]: paymentId={} orderId={} {} -> {}",
                partition,
                offset,
                event.paymentId(),
                event.merchantOrderId(),
                event.previousStatus(),
                event.newStatus()
        );
    }
}
