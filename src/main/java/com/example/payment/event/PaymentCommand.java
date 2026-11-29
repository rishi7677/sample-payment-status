package com.example.payment.event;

import com.example.payment.domain.PaymentStatus;
import java.math.BigDecimal;
import java.util.UUID;

/** Kafka command describing a requested payment write operation. */
public record PaymentCommand(
        Type type,
        UUID paymentId,
        String idempotencyKey,
        String merchantOrderId,
        BigDecimal amount,
        String currency,
        PaymentStatus status,
        String providerReference,
        String failureReason
) {
    public enum Type {
        CREATE,
        UPDATE_STATUS,
        DELETE
    }

    public static PaymentCommand create(
            UUID paymentId,
            String idempotencyKey,
            String merchantOrderId,
            BigDecimal amount,
            String currency
    ) {
        return new PaymentCommand(
                Type.CREATE, paymentId, idempotencyKey, merchantOrderId, amount, currency,
                null, null, null
        );
    }

    public static PaymentCommand updateStatus(
            UUID paymentId,
            PaymentStatus status,
            String providerReference,
            String failureReason
    ) {
        return new PaymentCommand(
                Type.UPDATE_STATUS, paymentId, null, null, null, null,
                status, providerReference, failureReason
        );
    }

    public static PaymentCommand delete(UUID paymentId) {
        return new PaymentCommand(
                Type.DELETE, paymentId, null, null, null, null,
                null, null, null
        );
    }
}
