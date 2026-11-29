package com.example.payment.controller;

import com.example.payment.domain.PaymentStatus;
import com.example.payment.dto.CreatePaymentRequest;
import com.example.payment.dto.PaymentAcceptedResponse;
import com.example.payment.dto.PaymentResponse;
import com.example.payment.dto.UpdatePaymentStatusRequest;
import com.example.payment.service.PaymentService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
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
     * Queues a payment creation command for asynchronous processing.
     *
     * @param idempotencyKey optional caller-provided key; a random key is generated when omitted
     * @param request validated payment details
     * @return HTTP 202 after Kafka acknowledges the command; the resource may not yet be readable
     */
    @PostMapping
    public CompletableFuture<ResponseEntity<PaymentAcceptedResponse>> createPayment(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody CreatePaymentRequest request
    ) {
        String resolvedKey = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? idempotencyKey
                : UUID.randomUUID().toString();

        return paymentService.createPayment(resolvedKey, request)
                .thenApply(paymentId -> accepted(paymentId, "Payment creation accepted for processing"));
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
     * Queues a provider or workflow status update for asynchronous processing.
     *
     * @param id payment identifier
     * @param request validated target status and optional provider details
     * @return HTTP 202 after Kafka acknowledges the command
     */
    @PatchMapping("/{id}/status")
    public CompletableFuture<ResponseEntity<PaymentAcceptedResponse>> updateStatus(
            @PathVariable UUID id,
            @Valid @RequestBody UpdatePaymentStatusRequest request
    ) {
        return paymentService.updatePaymentStatus(id, request)
                .thenApply(paymentId -> accepted(paymentId, "Payment status update accepted for processing"));
    }

    /**
     * Deletes a payment.
     *
     * @param id payment identifier
     * @return HTTP 202 after Kafka acknowledges the delete command
     */
    @DeleteMapping("/{id}")
    public CompletableFuture<ResponseEntity<PaymentAcceptedResponse>> deletePayment(@PathVariable UUID id) {
        return paymentService.deletePayment(id)
                .thenApply(paymentId -> accepted(paymentId, "Payment deletion accepted for processing"));
    }

    private ResponseEntity<PaymentAcceptedResponse> accepted(UUID paymentId, String message) {
        return ResponseEntity.accepted()
                .location(URI.create("/api/v1/payments/" + paymentId))
                .body(new PaymentAcceptedResponse(paymentId, "ACCEPTED", message));
    }
}
