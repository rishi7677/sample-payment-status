package com.example.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.example.payment.config.CacheNames;
import com.example.payment.domain.OutboxMessage;
import com.example.payment.domain.Payment;
import com.example.payment.domain.PaymentStatus;
import com.example.payment.dto.CreatePaymentRequest;
import com.example.payment.dto.PaymentResponse;
import com.example.payment.dto.UpdatePaymentStatusRequest;
import com.example.payment.event.PaymentCommand;
import com.example.payment.repository.OutboxMessageRepository;
import com.example.payment.repository.PaymentRepository;
import com.example.payment.repository.ProcessedPaymentCommandRepository;
import com.example.payment.service.PaymentCommandHandler;
import com.example.payment.service.PaymentService;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cache.CacheManager;

@SpringBootTest
class PaymentStatusServiceApplicationTests {

	@Autowired
	private PaymentService paymentService;

	@Autowired
	private PaymentRepository paymentRepository;

	@Autowired
	private OutboxMessageRepository outboxRepository;

	@Autowired
	private ProcessedPaymentCommandRepository processedCommandRepository;

	@Autowired
	private PaymentCommandHandler commandHandler;

	@Autowired
	private CacheManager cacheManager;

	@Test
	void contextLoads() {
	}

	@Test
	void commandsArePersistedByKafkaConsumerAndChangesCreateOutboxRecords() throws Exception {
		String idempotencyKey = UUID.randomUUID().toString();
		UUID paymentId = paymentService.createPayment(
				idempotencyKey,
				new CreatePaymentRequest("order-" + idempotencyKey, new BigDecimal("19.99"), "USD")
		).get(10, TimeUnit.SECONDS);
		assertEquals(
				paymentId,
				paymentService.createPayment(
						idempotencyKey,
						new CreatePaymentRequest("order-" + idempotencyKey, new BigDecimal("19.99"), "USD")
				).get(10, TimeUnit.SECONDS)
		);

		waitUntil(() -> paymentRepository.findById(paymentId)
				.map(payment -> payment.getStatus() == PaymentStatus.INITIATED)
				.orElse(false));
		assertOutboxPublished(paymentId, 1);
		PaymentCommand createCommand = PaymentCommand.create(
				paymentId,
				idempotencyKey,
				"order-" + idempotencyKey,
				new BigDecimal("19.99"),
				"USD"
		);
		assertFalse(commandHandler.handle(createCommand));
		assertEquals(1, processedCommandRepository.count());

		String pendingKey = "pending-" + idempotencyKey;
		paymentService.updatePaymentStatus(
				paymentId,
				pendingKey,
				new UpdatePaymentStatusRequest(PaymentStatus.PENDING, "provider-123", null)
		).get(10, TimeUnit.SECONDS);

		waitUntil(() -> paymentRepository.findById(paymentId)
				.map(payment -> payment.getStatus() == PaymentStatus.PENDING)
				.orElse(false));
		assertOutboxPublished(paymentId, 2);
		assertFalse(commandHandler.handle(PaymentCommand.updateStatus(
				paymentId,
				pendingKey,
				PaymentStatus.PENDING,
				"provider-123",
				null
		)));

		String processingKey = "processing-" + idempotencyKey;
		paymentService.updatePaymentStatus(
				paymentId,
				processingKey,
				new UpdatePaymentStatusRequest(PaymentStatus.PROCESSING, "provider-123", null)
		).get(10, TimeUnit.SECONDS);
		waitUntil(() -> paymentRepository.findById(paymentId)
				.map(payment -> payment.getStatus() == PaymentStatus.PROCESSING)
				.orElse(false));
		assertOutboxPublished(paymentId, 3);

		assertFalse(commandHandler.handle(PaymentCommand.updateStatus(
				paymentId,
				pendingKey,
				PaymentStatus.PENDING,
				"provider-123",
				null
		)));
		assertOutboxPublished(paymentId, 3);

		PaymentResponse cachedPayment = cacheManager.getCache(CacheNames.PAYMENT_BY_ID)
				.get(paymentId, PaymentResponse.class);
		assertNotNull(cachedPayment);
		assertEquals(PaymentStatus.PROCESSING, cachedPayment.status());
	}

	private void assertOutboxPublished(UUID paymentId, int expectedCount) throws Exception {
		waitUntil(() -> {
			List<OutboxMessage> messages = outboxRepository.findAll().stream()
					.filter(message -> message.getAggregateId().equals(paymentId.toString()))
					.toList();
			return messages.size() == expectedCount
					&& messages.stream().allMatch(message -> message.getPublishedAt() != null);
		});
	}

	private void waitUntil(BooleanSupplier condition) throws Exception {
		Instant deadline = Instant.now().plus(Duration.ofSeconds(10));
		while (Instant.now().isBefore(deadline)) {
			if (condition.getAsBoolean()) {
				return;
			}
			Thread.sleep(50);
		}
		Assertions.fail("Condition was not satisfied within the timeout");
	}

}
