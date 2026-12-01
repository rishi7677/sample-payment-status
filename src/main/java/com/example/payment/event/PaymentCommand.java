package com.example.payment.event;

import com.example.payment.domain.PaymentStatus;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.math.BigDecimal;
import java.util.UUID;

/** Kafka command describing a requested payment write operation. */
public record PaymentCommand(
        UUID commandId,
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
                commandId(Type.CREATE, paymentId, idempotencyKey),
                Type.CREATE, paymentId, idempotencyKey, merchantOrderId, amount, currency,
                null, null, null
        );
    }

    public static PaymentCommand updateStatus(
            UUID paymentId,
            String idempotencyKey,
            PaymentStatus status,
            String providerReference,
            String failureReason
    ) {
        return new PaymentCommand(
                commandId(Type.UPDATE_STATUS, paymentId, idempotencyKey),
                Type.UPDATE_STATUS, paymentId, idempotencyKey, null, null, null,
                status, providerReference, failureReason
        );
    }

    public static PaymentCommand delete(UUID paymentId, String idempotencyKey) {
        return new PaymentCommand(
                commandId(Type.DELETE, paymentId, idempotencyKey),
                Type.DELETE, paymentId, idempotencyKey, null, null, null,
                null, null, null
        );
    }

    public static UUID paymentIdForKey(String idempotencyKey) {
        return stableId("payment:" + idempotencyKey);
    }

    private static UUID commandId(Type type, UUID paymentId, String idempotencyKey) {
        return stableId(type.name() + ":" + paymentId + ":" + idempotencyKey);
    }

    private static UUID stableId(String value) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            ByteBuffer buffer = ByteBuffer.wrap(hash);
            long mostSignificantBits = (buffer.getLong() & 0xffffffffffff0fffL) | 0x0000000000008000L;
            long leastSignificantBits = (buffer.getLong() & 0x3fffffffffffffffL) | 0x8000000000000000L;
            return new UUID(mostSignificantBits, leastSignificantBits);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }
}
