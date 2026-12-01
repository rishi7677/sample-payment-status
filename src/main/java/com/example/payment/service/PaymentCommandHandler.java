package com.example.payment.service;

import com.example.payment.domain.OutboxMessage;
import com.example.payment.domain.Payment;
import com.example.payment.domain.PaymentStatus;
import com.example.payment.domain.ProcessedPaymentCommand;
import com.example.payment.event.PaymentCommand;
import com.example.payment.event.PaymentCommandRejectedEvent;
import com.example.payment.event.PaymentDeletedEvent;
import com.example.payment.event.OutboxMessageCreatedEvent;
import com.example.payment.event.PaymentStatusChangedEvent;
import com.example.payment.exception.InvalidStatusTransitionException;
import com.example.payment.exception.PaymentNotFoundException;
import com.example.payment.repository.OutboxMessageRepository;
import com.example.payment.repository.PaymentRepository;
import com.example.payment.repository.ProcessedPaymentCommandRepository;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/** Applies Kafka payment commands and publishes domain events within the transaction. */
@Service
public class PaymentCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(PaymentCommandHandler.class);
    private final PaymentRepository paymentRepository;
    private final OutboxMessageRepository outboxRepository;
    private final ProcessedPaymentCommandRepository processedCommandRepository;
    private final ApplicationEventPublisher eventPublisher;
    private final ObjectMapper objectMapper;

    public PaymentCommandHandler(
            PaymentRepository paymentRepository,
            OutboxMessageRepository outboxRepository,
            ProcessedPaymentCommandRepository processedCommandRepository,
            ApplicationEventPublisher eventPublisher,
            ObjectMapper objectMapper
    ) {
        this.paymentRepository = paymentRepository;
        this.outboxRepository = outboxRepository;
        this.processedCommandRepository = processedCommandRepository;
        this.eventPublisher = eventPublisher;
        this.objectMapper = objectMapper;
    }

    /** Validates and applies one command; writes are committed before event listeners run. */
    @Transactional
    public boolean handle(PaymentCommand command) {
        if (processedCommandRepository.existsById(command.commandId())) {
            log.info("Ignoring duplicate payment command id={}", command.commandId());
            return false;
        }
        processedCommandRepository.save(new ProcessedPaymentCommand(command.commandId()));

        try {
            switch (command.type()) {
                case CREATE -> createPayment(command);
                case UPDATE_STATUS -> updateStatus(command);
                case DELETE -> deletePayment(command);
            }
            return true;
        } catch (PaymentNotFoundException | InvalidStatusTransitionException ex) {
            log.warn(
                    "Rejecting payment command type={} paymentId={}: {}",
                    command.type(),
                    command.paymentId(),
                    ex.getMessage()
            );
            saveOutboxEvent(
                    command.paymentId(),
                    new PaymentCommandRejectedEvent(
                            UUID.randomUUID(),
                            command.paymentId(),
                            command.type().name(),
                            ex.getMessage(),
                            Instant.now()
                    )
            );
            return false;
        }
    }

    private void createPayment(PaymentCommand command) {
        if (paymentRepository.findByIdempotencyKey(command.idempotencyKey()).isPresent()) {
            return;
        }

        Payment payment = new Payment(
                command.paymentId(),
                command.idempotencyKey(),
                command.merchantOrderId(),
                command.amount(),
                command.currency()
        );
        Payment saved = paymentRepository.save(payment);
        PaymentStatusChangedEvent event = new PaymentStatusChangedEvent(
                UUID.randomUUID(),
                saved.getId(),
                saved.getMerchantOrderId(),
                null,
                saved.getStatus(),
                Instant.now()
        );
        saveOutboxEvent(saved.getId(), event);
        eventPublisher.publishEvent(event);
    }

    private void updateStatus(PaymentCommand command) {
        Payment payment = paymentRepository.findById(command.paymentId())
                .orElseThrow(() -> new PaymentNotFoundException(command.paymentId()));
        PaymentStatus previous = payment.transitionTo(
                command.status(),
                command.providerReference(),
                command.failureReason()
        );
        Payment saved = paymentRepository.save(payment);
        if (previous != saved.getStatus()) {
            PaymentStatusChangedEvent event = new PaymentStatusChangedEvent(
                    UUID.randomUUID(),
                    saved.getId(),
                    saved.getMerchantOrderId(),
                    previous,
                    saved.getStatus(),
                    Instant.now()
            );
            saveOutboxEvent(saved.getId(), event);
            eventPublisher.publishEvent(event);
        }
    }

    private void deletePayment(PaymentCommand command) {
        var existingPayment = paymentRepository.findById(command.paymentId());
        if (existingPayment.isEmpty()) {
            return;
        }
        Payment payment = existingPayment.get();
        paymentRepository.delete(payment);
        PaymentDeletedEvent event = new PaymentDeletedEvent(UUID.randomUUID(), payment.getId(), Instant.now());
        saveOutboxEvent(payment.getId(), event);
        eventPublisher.publishEvent(event);
    }

    private void saveOutboxEvent(UUID paymentId, Object event) {
        try {
            outboxRepository.save(new OutboxMessage(
                    paymentId.toString(),
                    event.getClass().getSimpleName(),
                    objectMapper.writeValueAsString(event)
            ));
            eventPublisher.publishEvent(new OutboxMessageCreatedEvent());
        } catch (JacksonException ex) {
            throw new IllegalStateException("Could not serialize payment event for outbox", ex);
        }
    }
}
