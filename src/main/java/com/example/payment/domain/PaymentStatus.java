package com.example.payment.domain;

import java.util.EnumSet;
import java.util.Set;

public enum PaymentStatus {
    INITIATED,
    PENDING,
    PROCESSING,
    SUCCESS,
    FAILED,
    CANCELLED,
    REFUNDED;

    /** Returns the states this status may transition into. */
    public Set<PaymentStatus> allowedNextStates() {
        return switch (this) {
            case INITIATED -> EnumSet.of(PENDING, PROCESSING, FAILED, CANCELLED);
            case PENDING -> EnumSet.of(PROCESSING, SUCCESS, FAILED, CANCELLED);
            case PROCESSING -> EnumSet.of(SUCCESS, FAILED);
            case SUCCESS -> EnumSet.of(REFUNDED);
            case FAILED, CANCELLED, REFUNDED -> EnumSet.noneOf(PaymentStatus.class);
        };
    }

    /** Checks whether a transition to the target status is allowed. */
    public boolean canTransitionTo(PaymentStatus target) {
        return allowedNextStates().contains(target);
    }
}
