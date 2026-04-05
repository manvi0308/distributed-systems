package com.example.notificationservice.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * The event this service receives from Kafka.
 *
 * This is an intentional copy of the same class in order-service.
 *
 * WHY DUPLICATE instead of sharing?
 *   In a real project you would extract this into a third Maven module
 *   called "shared-events" and both services would depend on it.
 *   For this starter project, duplication keeps setup simple —
 *   no need to build and install a shared library first.
 *
 * IMPORTANT: Field names and types must exactly match what order-service publishes.
 *   If they drift, Jackson will silently set mismatched fields to null.
 *
 * @NoArgsConstructor is REQUIRED — Jackson needs an empty constructor
 *   to deserialize JSON bytes back into this Java object.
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
