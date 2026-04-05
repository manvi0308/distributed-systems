package com.example.notificationservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the Notification Service.
 *
 * Responsibilities:
 *  1. Listen to the "order-placed-topic" Kafka topic
 *  2. Process each OrderPlacedEvent independently of the Order Service
 *  3. Simulate sending a confirmation email (log output in this demo)
 *
 * This service has NO HTTP endpoints for receiving orders — it only consumes from Kafka.
 * This is the key of async communication: the Order Service never calls this service
 * directly. They are completely decoupled.
 */
@SpringBootApplication
public class NotificationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
