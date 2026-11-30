package com.example.payment.service;

import com.example.payment.domain.OutboxMessage;
import com.example.payment.repository.OutboxMessageRepository;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxMessageService {

    private final OutboxMessageRepository outboxRepository;

    public OutboxMessageService(OutboxMessageRepository outboxRepository) {
        this.outboxRepository = outboxRepository;
    }

    @Transactional(readOnly = true)
    public Optional<OutboxMessage> findNextPending() {
        return outboxRepository.findFirstByPublishedAtIsNullOrderByCreatedAtAsc();
    }

    @Transactional
    public void markPublished(UUID id) {
        OutboxMessage message = outboxRepository.findById(id)
                .orElseThrow(() -> new IllegalStateException("Outbox message not found: " + id));
        message.markPublished();
    }
}
