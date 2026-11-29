package com.example.payment.dto;

import com.example.payment.domain.PaymentStatus;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

/** Validated input for changing a payment status. */
public record UpdatePaymentStatusRequest(
        @NotNull
        PaymentStatus status,

        @Size(max = 100)
        String providerReference,

        @Size(max = 255)
        String failureReason
) {}
