package com.example.payment.config;

public final class KafkaTopics {
    public static final String PAYMENT_COMMANDS = "payment-commands";
    public static final String PAYMENT_STATUS_EVENTS = "payment-status-events";

    private KafkaTopics() {}
}
