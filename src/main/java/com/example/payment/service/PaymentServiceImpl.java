package com.example.payment.service;

import com.example.payment.config.CacheNames;
import com.example.payment.domain.Payment;
import com.example.payment.domain.PaymentStatus;
import com.example.payment.dto.CreatePaymentRequest;
import com.example.payment.dto.PaymentResponse;
import com.example.payment.dto.UpdatePaymentStatusRequest;
import com.example.payment.event.PaymentStatusChangedEvent;
import com.example.payment.exception.PaymentNotFoundException;
import com.example.payment.repository.PaymentRepository;
import java.time.Instant;
import java.util.UUID;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentServiceImpl implements PaymentService {

    private final PaymentRepository paymentRepository;
    private final ApplicationEventPublisher eventPublisher;

    /** Creates the service with persistence and Spring application-event dependencies. */
    public PaymentServiceImpl(
            PaymentRepository paymentRepository,
            ApplicationEventPublisher eventPublisher
    ) {
        this.paymentRepository = paymentRepository;
        this.eventPublisher = eventPublisher;
    }

    /** Creates a payment and publishes an initial status event after commit. */
    @Override
    @Transactional
    @CachePut(value = CacheNames.PAYMENT_BY_ID, key = "#result.id()")
    public PaymentResponse createPayment(String idempotencyKey, CreatePaymentRequest request) {
        return paymentRepository.findByIdempotencyKey(idempotencyKey)
                .map(PaymentResponse::from)
                .orElseGet(() -> {
                    Payment payment = new Payment(
                            idempotencyKey,
                            request.merchantOrderId(),
                            request.amount(),
                            request.currency()
                    );
                    Payment saved = paymentRepository.save(payment);
                    eventPublisher.publishEvent(new PaymentStatusChangedEvent(
                            saved.getId(),
                            saved.getMerchantOrderId(),
                            null,
                            saved.getStatus(),
                            Instant.now()
                    ));
                    return PaymentResponse.from(saved);
                });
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

    /** Applies a valid transition, persists it, and publishes a change event. */
    @Override
    @Transactional
    @CachePut(value = CacheNames.PAYMENT_BY_ID, key = "#id")
    public PaymentResponse updatePaymentStatus(UUID id, UpdatePaymentStatusRequest request) {
        Payment payment = paymentRepository.findById(id)
                .orElseThrow(() -> new PaymentNotFoundException(id));

        PaymentStatus previous = payment.transitionTo(
                request.status(),
                request.providerReference(),
                request.failureReason()
        );
        Payment saved = paymentRepository.save(payment);

        if (previous != saved.getStatus()) {
            eventPublisher.publishEvent(new PaymentStatusChangedEvent(
                    saved.getId(),
                    saved.getMerchantOrderId(),
                    previous,
                    saved.getStatus(),
                    Instant.now()
            ));
        }
        return PaymentResponse.from(saved);
    }

    /** Deletes a payment and removes its cached representation. */
    @Override
    @Transactional
    @CacheEvict(value = CacheNames.PAYMENT_BY_ID, key = "#id")
    public void deletePayment(UUID id) {
        if (!paymentRepository.existsById(id)) {
            throw new PaymentNotFoundException(id);
        }
        paymentRepository.deleteById(id);
    }
}
