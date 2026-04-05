package com.example.orderservice.dto;

import com.example.orderservice.model.Order;
import com.example.orderservice.model.OrderStatus;
import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * What the API sends back to the client after placing an order.
 *
 * A static factory method (from) converts an Order entity to this DTO.
 * The client sees only what they need — internal DB fields stay private.
 */
@Data
@Builder
public class OrderResponse {

    private String orderId;
    private String customerName;
    private String customerEmail;
    private String productName;
    private Integer quantity;
    private Double totalAmount;
    private OrderStatus status;
    private LocalDateTime placedAt;
    private String message;

    /**
     * Converts an Order entity into a response DTO.
     * Called in the service layer after saving to the DB.
     */
    public static OrderResponse from(Order order, String message) {
        return OrderResponse.builder()
                .orderId(order.getId())
                .customerName(order.getCustomerName())
                .customerEmail(order.getCustomerEmail())
                .productName(order.getProductName())
                .quantity(order.getQuantity())
                .totalAmount(order.getTotalAmount())
                .status(order.getStatus())
                .placedAt(order.getPlacedAt())
                .message(message)
                .build();
    }
}
