package com.example.payment.event;

import com.example.payment.domain.PaymentStatus;
import java.time.Instant;
import java.util.UUID;

/** Immutable domain event published after a payment status changes. */
public record PaymentStatusChangedEvent(
        UUID eventId,
        UUID paymentId,
        String merchantOrderId,
        PaymentStatus previousStatus,
        PaymentStatus newStatus,
        Instant occurredAt
) {}
