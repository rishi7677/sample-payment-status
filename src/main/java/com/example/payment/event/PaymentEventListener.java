package com.example.payment.event;

import com.example.payment.config.CacheNames;
import com.example.payment.dto.PaymentResponse;
import com.example.payment.repository.PaymentRepository;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/** Updates the process-local cache after the payment transaction has committed. */
@Component
public class PaymentEventListener {

    private final PaymentRepository paymentRepository;
    private final Cache paymentCache;

    public PaymentEventListener(PaymentRepository paymentRepository, CacheManager cacheManager) {
        this.paymentRepository = paymentRepository;
        this.paymentCache = cacheManager.getCache(CacheNames.PAYMENT_BY_ID);
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onStatusChanged(PaymentStatusChangedEvent event) {
        paymentRepository.findById(event.paymentId())
                .map(PaymentResponse::from)
                .ifPresent(response -> paymentCache.put(event.paymentId(), response));
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onPaymentDeleted(PaymentDeletedEvent event) {
        paymentCache.evict(event.paymentId());
    }
}
