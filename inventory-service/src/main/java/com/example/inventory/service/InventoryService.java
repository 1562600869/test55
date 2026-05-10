package com.example.inventory.service;

import com.example.common.event.EventConstants;
import com.example.common.event.InventoryFailedEvent;
import com.example.common.event.InventoryReservedEvent;
import com.example.common.event.OrderCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryService {

    private static final String INVENTORY_KEY_PREFIX = "inventory:";

    private final RedisTemplate<String, Integer> redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public Integer getStock(String productId) {
        String key = INVENTORY_KEY_PREFIX + productId;
        Integer stock = redisTemplate.opsForValue().get(key);
        return stock != null ? stock : 0;
    }

    public void setStock(String productId, Integer quantity) {
        String key = INVENTORY_KEY_PREFIX + productId;
        redisTemplate.opsForValue().set(key, quantity);
    }

    public boolean reserve(String eventId, String orderId, String productId, Integer quantity) {
        String key = INVENTORY_KEY_PREFIX + productId;

        Integer currentStock = redisTemplate.opsForValue().get(key);
        if (currentStock == null || currentStock < quantity) {
            log.warn("Insufficient inventory: productId={}, required={}, available={}",
                    productId, quantity, currentStock != null ? currentStock : 0);
            publishInventoryFailed(eventId, orderId, productId, quantity, "Insufficient inventory");
            return false;
        }

        Long newStock = redisTemplate.opsForValue().decrement(key, quantity);
        if (newStock == null || newStock < 0) {
            if (newStock != null && newStock < 0) {
                redisTemplate.opsForValue().increment(key, quantity);
            }
            log.warn("Concurrent inventory reservation failed: productId={}", productId);
            publishInventoryFailed(eventId, orderId, productId, quantity, "Concurrent reservation failed");
            return false;
        }

        log.info("Inventory reserved: productId={}, quantity={}, remaining={}",
                productId, quantity, newStock);
        return true;
    }

    public void handleOrderCreated(OrderCreatedEvent event) {
        boolean reserved = reserve(event.getEventId(), event.getOrderId(), event.getProductId(), event.getQuantity());
        if (reserved) {
            publishInventoryReserved(event);
        }
    }

    private void publishInventoryReserved(OrderCreatedEvent source) {
        String eventId = UUID.randomUUID().toString();
        InventoryReservedEvent event = InventoryReservedEvent.builder()
                .orderId(source.getOrderId())
                .productId(source.getProductId())
                .quantity(source.getQuantity())
                .amount(source.getAmount())
                .userId(source.getUserId())
                .createdAt(Instant.now())
                .eventId(eventId)
                .build();

        kafkaTemplate.send(EventConstants.TOPIC_INVENTORY_RESERVED, source.getOrderId(), event).join();
        log.info("Published InventoryReservedEvent: eventId={}, orderId={}", eventId, source.getOrderId());
    }

    private void publishInventoryFailed(String sourceEventId, String orderId, String productId, Integer quantity, String reason) {
        String eventId = UUID.randomUUID().toString();
        InventoryFailedEvent event = InventoryFailedEvent.builder()
                .orderId(orderId)
                .productId(productId)
                .quantity(quantity)
                .reason(reason)
                .createdAt(Instant.now())
                .eventId(eventId)
                .build();

        kafkaTemplate.send(EventConstants.TOPIC_INVENTORY_FAILED, orderId, event).join();
        log.info("Published InventoryFailedEvent: eventId={}, orderId={}, reason={}", eventId, orderId, reason);
    }
}
