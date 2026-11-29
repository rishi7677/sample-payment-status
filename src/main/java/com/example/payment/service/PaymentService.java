package com.example.payment.service;

import com.example.payment.domain.PaymentStatus;
import com.example.payment.dto.CreatePaymentRequest;
import com.example.payment.dto.PaymentResponse;
import com.example.payment.dto.UpdatePaymentStatusRequest;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;

public interface PaymentService {

    /** Creates a payment or resolves an existing idempotent request. */
    PaymentResponse createPayment(String idempotencyKey, CreatePaymentRequest request);

    /** Retrieves a payment by identifier. */
    PaymentResponse getPayment(UUID id);

    /** Lists payments, optionally filtered by status. */
    Page<PaymentResponse> listPayments(PaymentStatus status, Pageable pageable);

    /** Validates and applies a payment status transition. */
    PaymentResponse updatePaymentStatus(UUID id, UpdatePaymentStatusRequest request);

    /** Deletes an existing payment. */
    void deletePayment(UUID id);
}
