package com.example.payment.event;

import java.time.Instant;
import java.util.UUID;

/** Event emitted after a payment is deleted. */
public record PaymentDeletedEvent(UUID eventId, UUID paymentId, Instant occurredAt) {}
