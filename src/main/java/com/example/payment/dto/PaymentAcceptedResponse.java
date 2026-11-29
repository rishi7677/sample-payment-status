package com.example.payment.dto;

import java.util.UUID;

/** Acknowledgment that a payment command has been accepted by Kafka. */
public record PaymentAcceptedResponse(UUID paymentId, String status, String message) {}
