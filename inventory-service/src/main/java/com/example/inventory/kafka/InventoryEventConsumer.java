package com.example.inventory.kafka;

import com.example.common.event.EventConstants;
import com.example.common.event.OrderCreatedEvent;
import com.example.inventory.service.InventoryService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventConsumer {

    private static final String PROCESSED_EVENTS_KEY = "inventory:processed_events";

    private final InventoryService inventoryService;
    private final RedisTemplate<String, Integer> redisTemplate;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = EventConstants.TOPIC_ORDER_CREATED,
            groupId = EventConstants.GROUP_INVENTORY,
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderCreated(OrderCreatedEvent event, Acknowledgment ack) {
        log.info("Received OrderCreatedEvent: eventId={}, orderId={}", event.getEventId(), event.getOrderId());

        try {
            if (isEventProcessed(event.getEventId())) {
                log.info("Event already processed, skipping: eventId={}", event.getEventId());
                ack.acknowledge();
                return;
            }

            inventoryService.handleOrderCreated(event);

            markEventProcessed(event.getEventId(), "OrderCreated");

            ack.acknowledge();
            log.info("Acknowledged OrderCreatedEvent: eventId={}", event.getEventId());
        } catch (Exception e) {
            log.error("Error processing OrderCreatedEvent: eventId={}, error={}", event.getEventId(), e.getMessage(), e);
            throw e;
        }
    }

    private boolean isEventProcessed(String eventId) {
        String key = PROCESSED_EVENTS_KEY + ":" + eventId;
        return Boolean.TRUE.equals(redisTemplate.hasKey(key));
    }

    private void markEventProcessed(String eventId, String eventType) throws JsonProcessingException {
        com.example.inventory.entity.ProcessedEvent processedEvent =
                com.example.inventory.entity.ProcessedEvent.builder()
                        .eventId(eventId)
                        .eventType(eventType)
                        .processedAt(Instant.now())
                        .build();

        String key = PROCESSED_EVENTS_KEY + ":" + eventId;
        String value = objectMapper.writeValueAsString(processedEvent);

        redisTemplate.opsForValue().set(key, 1, 7, TimeUnit.DAYS);
        log.info("Marked event as processed: eventId={}", eventId);
    }
}
