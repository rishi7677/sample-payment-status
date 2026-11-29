package com.example.payment.repository;

import com.example.payment.domain.Payment;
import com.example.payment.domain.PaymentStatus;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PaymentRepository extends JpaRepository<Payment, UUID> {

    /** Finds a payment by its caller-visible idempotency key. */
    Optional<Payment> findByIdempotencyKey(String idempotencyKey);

    /** Returns a page of payments matching the supplied status. */
    Page<Payment> findByStatus(PaymentStatus status, Pageable pageable);
}
