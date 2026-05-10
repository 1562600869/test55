package com.example.order.dto;

import com.example.order.entity.OrderStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderResponse {
    private String id;
    private String productId;
    private Integer quantity;
    private BigDecimal amount;
    private String userId;
    private OrderStatus status;
    private Instant createdAt;
    private Instant updatedAt;
}
