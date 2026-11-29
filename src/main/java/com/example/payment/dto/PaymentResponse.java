package com.example.payment.dto;

import com.example.payment.domain.Payment;
import com.example.payment.domain.PaymentStatus;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** API representation of a payment and its lifecycle metadata. */
public record PaymentResponse(
        UUID id,
        String idempotencyKey,
        String merchantOrderId,
        BigDecimal amount,
        String currency,
        PaymentStatus status,
        String providerReference,
        String failureReason,
        Long version,
        Instant createdAt,
        Instant updatedAt
) {
    /** Maps a persisted payment entity to its API response representation. */
    public static PaymentResponse from(Payment payment) {
        return new PaymentResponse(
                payment.getId(),
                payment.getIdempotencyKey(),
                payment.getMerchantOrderId(),
                payment.getAmount(),
                payment.getCurrency(),
                payment.getStatus(),
                payment.getProviderReference(),
                payment.getFailureReason(),
                payment.getVersion(),
                payment.getCreatedAt(),
                payment.getUpdatedAt()
        );
    }
}
