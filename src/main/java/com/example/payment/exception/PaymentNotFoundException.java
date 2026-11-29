package com.example.payment.exception;

import java.util.UUID;

public class PaymentNotFoundException extends RuntimeException {
    /** Creates an exception containing the missing payment identifier. */
    public PaymentNotFoundException(UUID id) {
        super("Payment not found: " + id);
    }
}
