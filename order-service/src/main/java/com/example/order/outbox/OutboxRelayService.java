package com.example.order.outbox;

import com.example.order.repository.OutboxMessageRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxRelayService {

    private final OutboxMessageRepository outboxMessageRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Scheduled(fixedRate = 1000)
    @Transactional
    public void relayPendingMessages() {
        List<OutboxMessage> messages = outboxMessageRepository.findByStatusInOrderByCreatedAtAsc(
                List.of(OutboxStatus.PENDING, OutboxStatus.FAILED)
        );

        for (OutboxMessage message : messages) {
            try {
                sendToKafka(message);
                message.setStatus(OutboxStatus.SENT);
                message.setSentAt(Instant.now());
                message.setErrorMessage(null);
                log.info("Successfully sent outbox message: id={}, topic={}", message.getId(), message.getTopic());
            } catch (Exception e) {
                log.error("Failed to send outbox message: id={}, topic={}, error={}",
                        message.getId(), message.getTopic(), e.getMessage());
                message.setStatus(OutboxStatus.FAILED);
                message.setErrorMessage(e.getMessage());
            }
        }
    }

    private void sendToKafka(OutboxMessage message) throws JsonProcessingException {
        Object payload = objectMapper.readValue(message.getPayload(), Object.class);
        kafkaTemplate.send(message.getTopic(), message.getKey(), payload).join();
    }
}
