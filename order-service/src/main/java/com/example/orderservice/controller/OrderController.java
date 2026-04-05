package com.example.orderservice.controller;

import com.example.orderservice.dto.OrderRequest;
import com.example.orderservice.dto.OrderResponse;
import com.example.orderservice.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * REST controller — the HTTP entry point for the Order Service.
 *
 * @RestController  = @Controller + @ResponseBody (auto-converts return values to JSON)
 * @RequestMapping  = all endpoints start with /api/orders
 *
 * @Valid on the request body triggers the validation annotations
 * defined in OrderRequest (e.g. @NotBlank, @Email).
 * If validation fails, Spring returns 400 Bad Request automatically.
 *
 * ENDPOINTS:
 *   POST   /api/orders              → place a new order
 *   GET    /api/orders              → get all orders
 *   GET    /api/orders/{id}         → get one order by ID
 *   GET    /api/orders/email/{email}→ get all orders for a customer
 */
@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public ResponseEntity<OrderResponse> placeOrder(@Valid @RequestBody OrderRequest request) {
        log.info("Received order request from customer={}", request.getCustomerName());
        OrderResponse response = orderService.placeOrder(request);
        // 201 CREATED is the correct status for a newly created resource
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @GetMapping
    public ResponseEntity<List<OrderResponse>> getAllOrders() {
        return ResponseEntity.ok(orderService.getAllOrders());
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrderById(@PathVariable String orderId) {
        return ResponseEntity.ok(orderService.getOrderById(orderId));
    }

    @GetMapping("/customer/{email}")
    public ResponseEntity<List<OrderResponse>> getOrdersByEmail(@PathVariable String email) {
        return ResponseEntity.ok(orderService.getOrdersByEmail(email));
    }
}
