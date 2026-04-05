package com.example.orderservice.model;

import jakarta.persistence.*;
import lombok.*;

import java.time.LocalDateTime;

/**
 * JPA Entity — maps to the "orders" table in H2.
 *
 * @Entity  tells JPA "this class is a database table"
 * @Table   names the table explicitly (avoids conflict with SQL reserved word "order")
 * @Id      marks the primary key
 * @GeneratedValue auto-increments the ID for each new row
 */
@Entity
@Table(name = "orders")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
@ToString
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;                    // UUID as the primary key

    @Column(nullable = false)
    private String customerName;

    @Column(nullable = false)
    private String customerEmail;

    @Column(nullable = false)
    private String productName;

    @Column(nullable = false)
    private Integer quantity;

    @Column(nullable = false)
    private Double totalAmount;

    @Enumerated(EnumType.STRING)          // store as "PENDING" string, not 0/1/2
    @Column(nullable = false)
    private OrderStatus status;

    @Column(nullable = false)
    private LocalDateTime placedAt;
}
