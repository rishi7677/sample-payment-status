package com.example.payment.service;

import com.example.payment.config.CacheNames;
import com.example.payment.config.KafkaTopics;
import com.example.payment.domain.Payment;
import com.example.payment.domain.PaymentStatus;
import com.example.payment.dto.CreatePaymentRequest;
import com.example.payment.dto.PaymentResponse;
import com.example.payment.dto.UpdatePaymentStatusRequest;
import com.example.payment.event.PaymentCommand;
import com.example.payment.exception.PaymentNotFoundException;
import com.example.payment.repository.PaymentRepository;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class PaymentServiceImpl implements PaymentService {

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    /** Creates the service with read access to payments and an asynchronous Kafka publisher. */
    public PaymentServiceImpl(
            PaymentRepository paymentRepository,
            KafkaTemplate<String, Object> kafkaTemplate
    ) {
        this.paymentRepository = paymentRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    /** Publishes a create command; the Kafka consumer performs the database write. */
    @Override
    @Transactional(readOnly = true)
    public CompletableFuture<UUID> createPayment(String idempotencyKey, CreatePaymentRequest request) {
        if (idempotencyKey.length() > 64) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Idempotency-Key must be at most 64 characters");
        }
        var existingPayment = paymentRepository.findByIdempotencyKey(idempotencyKey);
        if (existingPayment.isPresent()) {
            return CompletableFuture.completedFuture(existingPayment.get().getId());
        }

        UUID paymentId = paymentIdForKey(idempotencyKey);
        return publish(PaymentCommand.create(
                paymentId,
                idempotencyKey,
                request.merchantOrderId(),
                request.amount(),
                request.currency()
        ));
    }

    private UUID paymentIdForKey(String idempotencyKey) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(idempotencyKey.getBytes(StandardCharsets.UTF_8));
            ByteBuffer buffer = ByteBuffer.wrap(hash);
            long mostSignificantBits = (buffer.getLong() & 0xffffffffffff0fffL) | 0x0000000000008000L;
            long leastSignificantBits = (buffer.getLong() & 0x3fffffffffffffffL) | 0x8000000000000000L;
            return new UUID(mostSignificantBits, leastSignificantBits);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }

    /** Retrieves a payment; cache hits bypass repository access. */
    @Override
    @Transactional(readOnly = true)
    @Cacheable(value = CacheNames.PAYMENT_BY_ID, key = "#id")
    public PaymentResponse getPayment(UUID id) {
        Payment payment = paymentRepository.findById(id)
                .orElseThrow(() -> new PaymentNotFoundException(id));
        return PaymentResponse.from(payment);
    }

    /** Lists payments using status filtering or a full repository page. */
    @Override
    @Transactional(readOnly = true)
    public Page<PaymentResponse> listPayments(PaymentStatus status, Pageable pageable) {
        Page<Payment> page = (status != null)
                ? paymentRepository.findByStatus(status, pageable)
                : paymentRepository.findAll(pageable);
        return page.map(PaymentResponse::from);
    }

    /** Publishes a status command; the Kafka consumer validates and persists the transition. */
    @Override
    public CompletableFuture<UUID> updatePaymentStatus(UUID id, UpdatePaymentStatusRequest request) {
        return publish(PaymentCommand.updateStatus(
                id,
                request.status(),
                request.providerReference(),
                request.failureReason()
        ));
    }

    /** Publishes a delete command; the Kafka consumer performs the database delete. */
    @Override
    public CompletableFuture<UUID> deletePayment(UUID id) {
        return publish(PaymentCommand.delete(id));
    }

    private CompletableFuture<UUID> publish(PaymentCommand command) {
        return kafkaTemplate.send(KafkaTopics.PAYMENT_COMMANDS, command.paymentId().toString(), command)
                .thenApply(result -> command.paymentId())
                .exceptionallyCompose(error -> CompletableFuture.failedFuture(
                        new ResponseStatusException(
                                HttpStatus.SERVICE_UNAVAILABLE,
                                "Payment command could not be accepted by Kafka",
                                error
                        )
                ));
    }
}
