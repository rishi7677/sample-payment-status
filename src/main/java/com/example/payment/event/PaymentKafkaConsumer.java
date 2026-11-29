package com.example.payment.event;

import com.example.payment.config.KafkaTopics;
import com.example.payment.service.PaymentCommandHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class PaymentKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentKafkaConsumer.class);
    private final PaymentCommandHandler commandHandler;

    public PaymentKafkaConsumer(PaymentCommandHandler commandHandler) {
        this.commandHandler = commandHandler;
    }

    /** Applies a command and acknowledges it only after the database transaction completes. */
    @KafkaListener(topics = KafkaTopics.PAYMENT_COMMANDS, groupId = "payment-command-group")
    public void consume(
            PaymentCommand command,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        boolean applied = commandHandler.handle(command);
        log.info(
                "Processed Kafka command [partition={}, offset={}]: type={} paymentId={} applied={}",
                partition,
                offset,
                command.type(),
                command.paymentId(),
                applied
        );
    }
}
