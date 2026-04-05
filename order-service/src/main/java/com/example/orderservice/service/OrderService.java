package com.example.orderservice.service;

import com.example.orderservice.dto.OrderRequest;
import com.example.orderservice.dto.OrderResponse;
import com.example.orderservice.event.OrderPlacedEvent;
import com.example.orderservice.model.Order;
import com.example.orderservice.model.OrderStatus;
import com.example.orderservice.producer.OrderEventProducer;
import com.example.orderservice.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Core business logic for the Order Service.
 *
 * @Transactional on placeOrder() means:
 *   - The DB save and the status update happen in ONE database transaction
 *   - If anything fails before commit, the DB rolls back automatically
 *   - But NOTE: Kafka publish is NOT part of the DB transaction —
 *     if Kafka fails after DB commit, the order is saved but the event is lost.
 *     In production, you'd use the "Outbox Pattern" to solve this.
 *
 * Flow inside placeOrder():
 *   1. Build Order entity with PENDING status
 *   2. Save to H2 — gets a UUID assigned
 *   3. Build the Kafka event from the saved entity
 *   4. Publish to Kafka (async — fire and don't wait)
 *   5. Return OrderResponse to the controller
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;

    @Transactional
    public OrderResponse placeOrder(OrderRequest request) {
        log.info("Placing order for customer={} product={}",
                request.getCustomerName(), request.getProductName());

        // Step 1: Build the entity
        Order order = Order.builder()
                .customerName(request.getCustomerName())
                .customerEmail(request.getCustomerEmail())
                .productName(request.getProductName())
                .quantity(request.getQuantity())
                .totalAmount(request.getQuantity() * request.getPricePerUnit())
                .status(OrderStatus.CONFIRMED)
                .placedAt(LocalDateTime.now())
                .build();

        // Step 2: Persist to H2 — Spring generates and assigns the UUID id here
        Order savedOrder = orderRepository.save(order);
        log.info("Order saved to DB with id={}", savedOrder.getId());

        // Step 3: Build the Kafka event — contains exactly what consumers need
        OrderPlacedEvent event = OrderPlacedEvent.builder()
                .orderId(savedOrder.getId())
                .customerName(savedOrder.getCustomerName())
                .customerEmail(savedOrder.getCustomerEmail())
                .productName(savedOrder.getProductName())
                .quantity(savedOrder.getQuantity())
                .totalAmount(savedOrder.getTotalAmount())
                .status(savedOrder.getStatus().name())
                .placedAt(savedOrder.getPlacedAt())
                .build();

        // Step 4: Publish to Kafka — does NOT block the current thread
        orderEventProducer.publishOrderPlacedEvent(event);

        // Step 5: Return response immediately — Notification Service will act independently
        return OrderResponse.from(savedOrder,
                "Order placed successfully! Confirmation email will be sent shortly.");
    }

    public OrderResponse getOrderById(String orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new RuntimeException("Order not found with id: " + orderId));
        return OrderResponse.from(order, "Order retrieved successfully");
    }

    public List<OrderResponse> getAllOrders() {
        return orderRepository.findAll()
                .stream()
                .map(order -> OrderResponse.from(order, "OK"))
                .collect(Collectors.toList());
    }

    public List<OrderResponse> getOrdersByEmail(String email) {
        return orderRepository.findByCustomerEmail(email)
                .stream()
                .map(order -> OrderResponse.from(order, "OK"))
                .collect(Collectors.toList());
    }
}
