package com.example.payment.repository;

import com.example.payment.domain.OutboxMessage;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxMessageRepository extends JpaRepository<OutboxMessage, UUID> {

    Optional<OutboxMessage> findFirstByPublishedAtIsNullOrderByCreatedAtAsc();
}
