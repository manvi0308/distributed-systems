package com.example.orderservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the Order Service.
 *
 * Responsibilities:
 *  1. Accept order placement requests via REST
 *  2. Persist orders to the H2 database
 *  3. Publish an OrderPlacedEvent to Kafka so other services
 *     (like Notification Service) can react without being coupled to this service
 */
@SpringBootApplication
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
