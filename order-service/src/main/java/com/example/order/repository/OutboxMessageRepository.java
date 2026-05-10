package com.example.order.repository;

import com.example.order.outbox.OutboxMessage;
import com.example.order.outbox.OutboxStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface OutboxMessageRepository extends JpaRepository<OutboxMessage, Long> {
    List<OutboxMessage> findByStatusInOrderByCreatedAtAsc(List<OutboxStatus> statuses);
}
