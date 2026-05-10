package com.example.payment.kafka;

import com.example.common.event.EventConstants;
import com.example.common.event.InventoryReservedEvent;
import com.example.payment.service.PaymentService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentEventConsumer {

    private static final String PROCESSED_EVENTS_KEY = "payment:processed_events";

    private final PaymentService paymentService;
    private final RedisTemplate<String, Integer> redisTemplate;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = EventConstants.TOPIC_INVENTORY_RESERVED,
            groupId = EventConstants.GROUP_PAYMENT,
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleInventoryReserved(InventoryReservedEvent event, Acknowledgment ack) {
        log.info("Received InventoryReservedEvent: eventId={}, orderId={}", event.getEventId(), event.getOrderId());

        try {
            if (isEventProcessed(event.getEventId())) {
                log.info("Event already processed, skipping: eventId={}", event.getEventId());
                ack.acknowledge();
                return;
            }

            paymentService.processPayment(event);

            markEventProcessed(event.getEventId(), "InventoryReserved");

            ack.acknowledge();
            log.info("Acknowledged InventoryReservedEvent: eventId={}", event.getEventId());
        } catch (Exception e) {
            log.error("Error processing InventoryReservedEvent: eventId={}, error={}", event.getEventId(), e.getMessage(), e);
            throw e;
        }
    }

    private boolean isEventProcessed(String eventId) {
        String key = PROCESSED_EVENTS_KEY + ":" + eventId;
        return Boolean.TRUE.equals(redisTemplate.hasKey(key));
    }

    private void markEventProcessed(String eventId, String eventType) throws JsonProcessingException {
        String key = PROCESSED_EVENTS_KEY + ":" + eventId;
        redisTemplate.opsForValue().set(key, 1, 7, TimeUnit.DAYS);
        log.info("Marked event as processed: eventId={}", eventId);
    }
}
