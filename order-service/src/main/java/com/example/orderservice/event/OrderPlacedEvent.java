package com.example.orderservice.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * The event published to Kafka when an order is placed.
 *
 * WHY a separate event class and not just reuse Order entity?
 *   • Kafka messages should be a stable, versioned contract
 *   • The entity can change its DB schema without breaking consumers
 *   • Events are immutable facts: "an order WAS placed" — past tense
 *
 * This class must have @NoArgsConstructor because Jackson (the JSON library)
 * needs an empty constructor to deserialize the JSON back into an object
 * on the consumer side.
 *
 * NOTE: This same class is duplicated in notification-service/event/
 *       In a real project you'd extract it into a shared library (Maven module).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderPlacedEvent {

    private String orderId;
    private String customerName;
    private String customerEmail;
    private String productName;
    private Integer quantity;
    private Double totalAmount;
    private String status;
    private LocalDateTime placedAt;
}
