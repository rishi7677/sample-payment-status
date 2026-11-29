package com.example.payment.dto;

import jakarta.validation.constraints.*;
import java.math.BigDecimal;

/** Validated input for creating a payment. */
public record CreatePaymentRequest(
        @NotBlank @Size(max = 64)
        String merchantOrderId,

        @NotNull @DecimalMin(value = "0.01") @Digits(integer = 15, fraction = 4)
        BigDecimal amount,

        @NotBlank @Pattern(regexp = "^[A-Z]{3}$", message = "Currency must be a 3-letter ISO code")
        String currency
) {}
