package com.example.payment.exception;

import com.example.payment.domain.PaymentStatus;
import java.util.UUID;

public class InvalidStatusTransitionException extends RuntimeException {
    /** Creates an exception describing an invalid status transition. */
    public InvalidStatusTransitionException(UUID id, PaymentStatus from, PaymentStatus to) {
        super("Invalid status transition for payment " + id + ": " + from + " -> " + to);
    }
}
