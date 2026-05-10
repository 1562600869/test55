package com.example.order.service;

import com.example.common.event.EventConstants;
import com.example.common.event.OrderCreatedEvent;
import com.example.order.dto.CreateOrderRequest;
import com.example.order.dto.OrderResponse;
import com.example.order.entity.Order;
import com.example.order.entity.OrderStatus;
import com.example.order.entity.ProcessedEvent;
import com.example.order.outbox.OutboxMessage;
import com.example.order.outbox.OutboxStatus;
import com.example.order.repository.OrderRepository;
import com.example.order.repository.OutboxMessageRepository;
import com.example.order.repository.ProcessedEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxMessageRepository outboxMessageRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) throws JsonProcessingException {
        String orderId = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();

        Order order = Order.builder()
                .id(orderId)
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .amount(request.getAmount())
                .userId(request.getUserId())
                .status(OrderStatus.PENDING)
                .build();

        Order savedOrder = orderRepository.save(order);

        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .orderId(orderId)
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .amount(request.getAmount())
                .userId(request.getUserId())
                .createdAt(Instant.now())
                .eventId(eventId)
                .build();

        OutboxMessage outboxMessage = OutboxMessage.builder()
                .topic(EventConstants.TOPIC_ORDER_CREATED)
                .key(orderId)
                .payload(objectMapper.writeValueAsString(event))
                .status(OutboxStatus.PENDING)
                .build();

        outboxMessageRepository.save(outboxMessage);

        log.info("Created order: id={}, eventId={}", orderId, eventId);

        return toResponse(savedOrder);
    }

    @Transactional
    public void handleInventoryReserved(String eventId, String orderId) {
        if (isEventProcessed(eventId)) {
            log.info("Event already processed: eventId={}", eventId);
            return;
        }

        Optional<Order> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            log.warn("Order not found: orderId={}", orderId);
            return;
        }

        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            log.info("Order already in final state: orderId={}, status={}", orderId, order.getStatus());
            markEventProcessed(eventId, "InventoryReserved");
            return;
        }

        order.setStatus(OrderStatus.PENDING);
        orderRepository.save(order);
        markEventProcessed(eventId, "InventoryReserved");
        log.info("Inventory reserved, order confirmed pending payment: orderId={}", orderId);
    }

    @Transactional
    public void handleInventoryFailed(String eventId, String orderId, String reason) {
        if (isEventProcessed(eventId)) {
            log.info("Event already processed: eventId={}", eventId);
            return;
        }

        Optional<Order> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            log.warn("Order not found: orderId={}", orderId);
            return;
        }

        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            log.info("Order already in final state: orderId={}, status={}", orderId, order.getStatus());
            markEventProcessed(eventId, "InventoryFailed");
            return;
        }

        order.setStatus(OrderStatus.CANCELLED);
        orderRepository.save(order);
        markEventProcessed(eventId, "InventoryFailed");
        log.info("Inventory failed, order cancelled: orderId={}, reason={}", orderId, reason);
    }

    @Transactional
    public void handlePaymentSucceeded(String eventId, String orderId) {
        if (isEventProcessed(eventId)) {
            log.info("Event already processed: eventId={}", eventId);
            return;
        }

        Optional<Order> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            log.warn("Order not found: orderId={}", orderId);
            return;
        }

        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            log.info("Order already in final state: orderId={}, status={}", orderId, order.getStatus());
            markEventProcessed(eventId, "PaymentSucceeded");
            return;
        }

        order.setStatus(OrderStatus.CONFIRMED);
        orderRepository.save(order);
        markEventProcessed(eventId, "PaymentSucceeded");
        log.info("Payment succeeded, order confirmed: orderId={}", orderId);
    }

    @Transactional
    public void handlePaymentFailed(String eventId, String orderId, String reason) {
        if (isEventProcessed(eventId)) {
            log.info("Event already processed: eventId={}", eventId);
            return;
        }

        Optional<Order> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            log.warn("Order not found: orderId={}", orderId);
            return;
        }

        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            log.info("Order already in final state: orderId={}, status={}", orderId, order.getStatus());
            markEventProcessed(eventId, "PaymentFailed");
            return;
        }

        order.setStatus(OrderStatus.CANCELLED);
        orderRepository.save(order);
        markEventProcessed(eventId, "PaymentFailed");
        log.info("Payment failed, order cancelled: orderId={}, reason={}", orderId, reason);
    }

    private boolean isEventProcessed(String eventId) {
        return processedEventRepository.existsByEventId(eventId);
    }

    private void markEventProcessed(String eventId, String eventType) {
        ProcessedEvent processedEvent = ProcessedEvent.builder()
                .eventId(eventId)
                .eventType(eventType)
                .build();
        processedEventRepository.save(processedEvent);
    }

    public OrderResponse getOrder(String orderId) {
        return orderRepository.findById(orderId)
                .map(this::toResponse)
                .orElse(null);
    }

    private OrderResponse toResponse(Order order) {
        return OrderResponse.builder()
                .id(order.getId())
                .productId(order.getProductId())
                .quantity(order.getQuantity())
                .amount(order.getAmount())
                .userId(order.getUserId())
                .status(order.getStatus())
                .createdAt(order.getCreatedAt())
                .updatedAt(order.getUpdatedAt())
                .build();
    }
}
