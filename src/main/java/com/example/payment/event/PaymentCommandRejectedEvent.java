package com.example.payment.event;

import java.time.Instant;
import java.util.UUID;

/** Event published when a payment command cannot be applied. */
public record PaymentCommandRejectedEvent(
        UUID eventId,
        UUID paymentId,
        String commandType,
        String reason,
        Instant occurredAt
) {}
