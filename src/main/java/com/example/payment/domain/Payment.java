package com.example.payment.domain;

import com.example.payment.exception.InvalidStatusTransitionException;
import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(
        name = "payments",
        indexes = {
                @Index(name = "idx_payments_merchant_order", columnList = "merchant_order_id"),
                @Index(name = "idx_payments_status", columnList = "status")
        }
)
public class Payment {

    @Id
    private UUID id;

    @Column(name = "idempotency_key", nullable = false, unique = true, updatable = false, length = 64)
    private String idempotencyKey;

    @Column(name = "merchant_order_id", nullable = false, length = 64)
    private String merchantOrderId;

    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Column(nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private PaymentStatus status;

    @Column(name = "provider_reference", length = 100)
    private String providerReference;

    @Column(name = "failure_reason", length = 255)
    private String failureReason;

    @Version
    private Long version;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Payment() {
        // Required by JPA
    }

    /** Creates a new initiated payment and normalizes its currency. */
    public Payment(
            UUID id,
            String idempotencyKey,
            String merchantOrderId,
            BigDecimal amount,
            String currency
    ) {
        this.id = id;
        this.idempotencyKey = idempotencyKey;
        this.merchantOrderId = merchantOrderId;
        this.amount = amount;
        this.currency = currency.toUpperCase();
        this.status = PaymentStatus.INITIATED;
    }

    /** Sets initial timestamps immediately before the entity is inserted. */
    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    /** Refreshes the update timestamp immediately before the entity is changed. */
    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }

    /**
     * Changes this payment to a valid next state and returns the previous state.
     *
     * @param nextStatus desired target status
     * @param providerReference optional provider identifier
     * @param failureReason optional reason retained only for failed payments
     * @return the status before the transition
     * @throws InvalidStatusTransitionException if the transition is not allowed
     */
    public PaymentStatus transitionTo(PaymentStatus nextStatus, String providerReference, String failureReason) {
        if (this.status == nextStatus) {
            return this.status;
        }
        if (!this.status.canTransitionTo(nextStatus)) {
            throw new InvalidStatusTransitionException(this.id, this.status, nextStatus);
        }
        PaymentStatus previous = this.status;
        this.status = nextStatus;
        if (providerReference != null && !providerReference.isBlank()) {
            this.providerReference = providerReference;
        }
        this.failureReason = (nextStatus == PaymentStatus.FAILED) ? failureReason : null;
        return previous;
    }

    /** @return the payment identifier */
    public UUID getId() { return id; }

    /** @return the caller-provided idempotency key */
    public String getIdempotencyKey() { return idempotencyKey; }

    /** @return the merchant order identifier */
    public String getMerchantOrderId() { return merchantOrderId; }

    /** @return the payment amount */
    public BigDecimal getAmount() { return amount; }

    /** @return the normalized three-letter currency code */
    public String getCurrency() { return currency; }

    /** @return the current payment status */
    public PaymentStatus getStatus() { return status; }

    /** @return the optional provider reference */
    public String getProviderReference() { return providerReference; }

    /** @return the optional failure reason */
    public String getFailureReason() { return failureReason; }

    /** @return the optimistic-lock version */
    public Long getVersion() { return version; }

    /** @return the creation timestamp */
    public Instant getCreatedAt() { return createdAt; }

    /** @return the latest update timestamp */
    public Instant getUpdatedAt() { return updatedAt; }
}
