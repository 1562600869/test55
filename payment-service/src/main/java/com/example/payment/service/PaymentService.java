package com.example.payment.service;

import com.example.common.event.EventConstants;
import com.example.common.event.InventoryReservedEvent;
import com.example.common.event.PaymentFailedEvent;
import com.example.common.event.PaymentSucceededEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Random;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentService {

    private static final double FAILURE_RATE = 0.2;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Random random = new Random();

    public void processPayment(InventoryReservedEvent event) {
        String orderId = event.getOrderId();
        log.info("Processing payment: orderId={}, amount={}", orderId, event.getAmount());

        boolean success = random.nextDouble() >= FAILURE_RATE;

        if (success) {
            String paymentId = UUID.randomUUID().toString();
            log.info("Payment succeeded: orderId={}, paymentId={}", orderId, paymentId);
            publishPaymentSucceeded(event, paymentId);
        } else {
            log.info("Payment failed: orderId={}", orderId);
            publishPaymentFailed(event, "Payment gateway error (simulated)");
        }
    }

    private void publishPaymentSucceeded(InventoryReservedEvent source, String paymentId) {
        String eventId = UUID.randomUUID().toString();
        PaymentSucceededEvent event = PaymentSucceededEvent.builder()
                .orderId(source.getOrderId())
                .amount(source.getAmount())
                .paymentId(paymentId)
                .createdAt(Instant.now())
                .eventId(eventId)
                .build();

        kafkaTemplate.send(EventConstants.TOPIC_PAYMENT_SUCCEEDED, source.getOrderId(), event).join();
        log.info("Published PaymentSucceededEvent: eventId={}, orderId={}", eventId, source.getOrderId());
    }

    private void publishPaymentFailed(InventoryReservedEvent source, String reason) {
        String eventId = UUID.randomUUID().toString();
        PaymentFailedEvent event = PaymentFailedEvent.builder()
                .orderId(source.getOrderId())
                .amount(source.getAmount())
                .reason(reason)
                .createdAt(Instant.now())
                .eventId(eventId)
                .build();

        kafkaTemplate.send(EventConstants.TOPIC_PAYMENT_FAILED, source.getOrderId(), event).join();
        log.info("Published PaymentFailedEvent: eventId={}, orderId={}, reason={}", eventId, source.getOrderId(), reason);
    }
}
