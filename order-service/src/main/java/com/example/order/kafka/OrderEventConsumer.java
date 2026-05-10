package com.example.order.kafka;

import com.example.common.event.EventConstants;
import com.example.common.event.InventoryFailedEvent;
import com.example.common.event.InventoryReservedEvent;
import com.example.common.event.PaymentFailedEvent;
import com.example.common.event.PaymentSucceededEvent;
import com.example.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final OrderService orderService;

    @KafkaListener(
            topics = EventConstants.TOPIC_INVENTORY_RESERVED,
            groupId = EventConstants.GROUP_ORDER,
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleInventoryReserved(InventoryReservedEvent event, Acknowledgment ack) {
        log.info("Received InventoryReservedEvent: eventId={}, orderId={}", event.getEventId(), event.getOrderId());
        try {
            orderService.handleInventoryReserved(event.getEventId(), event.getOrderId());
            ack.acknowledge();
            log.info("Acknowledged InventoryReservedEvent: eventId={}", event.getEventId());
        } catch (Exception e) {
            log.error("Error processing InventoryReservedEvent: eventId={}, error={}", event.getEventId(), e.getMessage(), e);
            throw e;
        }
    }

    @KafkaListener(
            topics = EventConstants.TOPIC_INVENTORY_FAILED,
            groupId = EventConstants.GROUP_ORDER,
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleInventoryFailed(InventoryFailedEvent event, Acknowledgment ack) {
        log.info("Received InventoryFailedEvent: eventId={}, orderId={}", event.getEventId(), event.getOrderId());
        try {
            orderService.handleInventoryFailed(event.getEventId(), event.getOrderId(), event.getReason());
            ack.acknowledge();
            log.info("Acknowledged InventoryFailedEvent: eventId={}", event.getEventId());
        } catch (Exception e) {
            log.error("Error processing InventoryFailedEvent: eventId={}, error={}", event.getEventId(), e.getMessage(), e);
            throw e;
        }
    }

    @KafkaListener(
            topics = EventConstants.TOPIC_PAYMENT_SUCCEEDED,
            groupId = EventConstants.GROUP_ORDER,
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handlePaymentSucceeded(PaymentSucceededEvent event, Acknowledgment ack) {
        log.info("Received PaymentSucceededEvent: eventId={}, orderId={}", event.getEventId(), event.getOrderId());
        try {
            orderService.handlePaymentSucceeded(event.getEventId(), event.getOrderId());
            ack.acknowledge();
            log.info("Acknowledged PaymentSucceededEvent: eventId={}", event.getEventId());
        } catch (Exception e) {
            log.error("Error processing PaymentSucceededEvent: eventId={}, error={}", event.getEventId(), e.getMessage(), e);
            throw e;
        }
    }

    @KafkaListener(
            topics = EventConstants.TOPIC_PAYMENT_FAILED,
            groupId = EventConstants.GROUP_ORDER,
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handlePaymentFailed(PaymentFailedEvent event, Acknowledgment ack) {
        log.info("Received PaymentFailedEvent: eventId={}, orderId={}", event.getEventId(), event.getOrderId());
        try {
            orderService.handlePaymentFailed(event.getEventId(), event.getOrderId(), event.getReason());
            ack.acknowledge();
            log.info("Acknowledged PaymentFailedEvent: eventId={}", event.getEventId());
        } catch (Exception e) {
            log.error("Error processing PaymentFailedEvent: eventId={}, error={}", event.getEventId(), e.getMessage(), e);
            throw e;
        }
    }
}
