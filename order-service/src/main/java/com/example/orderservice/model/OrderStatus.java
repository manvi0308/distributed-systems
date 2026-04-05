package com.example.orderservice.model;

/**
 * Lifecycle states of an order.
 *
 * PENDING   → order received, not yet confirmed
 * CONFIRMED → saved to DB and Kafka event published successfully
 * FAILED    → something went wrong during placement
 */
public enum OrderStatus {
    PENDING,
    CONFIRMED,
    FAILED
}
