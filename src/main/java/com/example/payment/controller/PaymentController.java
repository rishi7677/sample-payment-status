package com.example.payment.controller;

import com.example.payment.domain.PaymentStatus;
import com.example.payment.dto.CreatePaymentRequest;
import com.example.payment.dto.PaymentResponse;
import com.example.payment.dto.UpdatePaymentStatusRequest;
import com.example.payment.service.PaymentService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    private final PaymentService paymentService;

    /** Creates the REST controller with the payment service dependency. */
    public PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    /**
     * Creates a payment or returns the existing payment for the supplied idempotency key.
     *
     * @param idempotencyKey optional caller-provided key; a random key is generated when omitted
     * @param request validated payment details
     * @return HTTP 201 with the created or previously existing payment
     */
    @PostMapping
    public ResponseEntity<PaymentResponse> createPayment(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody CreatePaymentRequest request
    ) {
        String resolvedKey = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? idempotencyKey
                : UUID.randomUUID().toString();

        PaymentResponse response = paymentService.createPayment(resolvedKey, request);
        return ResponseEntity
                .created(URI.create("/api/v1/payments/" + response.id()))
                .body(response);
    }

    /**
     * Retrieves one payment by its UUID.
     *
     * @param id payment identifier
     * @return HTTP 200 with the payment
     */
    @GetMapping("/{id}")
    public ResponseEntity<PaymentResponse> getPayment(@PathVariable UUID id) {
        return ResponseEntity.ok(paymentService.getPayment(id));
    }

    /**
     * Lists payments with optional status filtering and pagination.
     *
     * @param status optional payment status filter
     * @param pageable page number, size, and sort configuration
     * @return a paginated payment response
     */
    @GetMapping
    public ResponseEntity<Page<PaymentResponse>> listPayments(
            @RequestParam(required = false) PaymentStatus status,
            @PageableDefault(size = 20, sort = "createdAt") Pageable pageable
    ) {
        return ResponseEntity.ok(paymentService.listPayments(status, pageable));
    }

    /**
     * Applies a provider or workflow status update to a payment.
     *
     * @param id payment identifier
     * @param request validated target status and optional provider details
     * @return the updated payment
     */
    @PatchMapping("/{id}/status")
    public ResponseEntity<PaymentResponse> updateStatus(
            @PathVariable UUID id,
            @Valid @RequestBody UpdatePaymentStatusRequest request
    ) {
        return ResponseEntity.ok(paymentService.updatePaymentStatus(id, request));
    }

    /**
     * Deletes a payment.
     *
     * @param id payment identifier
     * @return HTTP 204 after successful deletion
     */
    @DeleteMapping("/{id}")
    public ResponseEntity<Void> deletePayment(@PathVariable UUID id) {
        paymentService.deletePayment(id);
        return ResponseEntity.noContent().build();
    }
}
