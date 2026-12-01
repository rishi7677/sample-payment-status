package com.example.payment.service;

import com.example.payment.domain.PaymentStatus;
import com.example.payment.dto.CreatePaymentRequest;
import com.example.payment.dto.PaymentResponse;
import com.example.payment.dto.UpdatePaymentStatusRequest;
import java.util.concurrent.CompletableFuture;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;

public interface PaymentService {

    /** Publishes a create command and returns its deterministic payment identifier after broker acknowledgment. */
    CompletableFuture<UUID> createPayment(String idempotencyKey, CreatePaymentRequest request);

    /** Retrieves a payment by identifier. */
    PaymentResponse getPayment(UUID id);

    /** Lists payments, optionally filtered by status. */
    Page<PaymentResponse> listPayments(PaymentStatus status, Pageable pageable);

    /** Publishes a status-change command for asynchronous validation and persistence. */
    CompletableFuture<UUID> updatePaymentStatus(
            UUID id,
            String idempotencyKey,
            UpdatePaymentStatusRequest request
    );

    /** Publishes a delete command for asynchronous processing. */
    CompletableFuture<UUID> deletePayment(UUID id, String idempotencyKey);
}
