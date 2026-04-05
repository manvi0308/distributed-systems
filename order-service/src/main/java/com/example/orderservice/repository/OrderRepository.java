package com.example.orderservice.repository;

import com.example.orderservice.model.Order;
import com.example.orderservice.model.OrderStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * Spring Data JPA repository for Order.
 *
 * By extending JpaRepository<Order, String> Spring auto-generates:
 *   save(), findById(), findAll(), deleteById(), count() etc.
 *
 * You never write SQL — Spring translates method names to queries:
 *   findByCustomerEmail  →  SELECT * FROM orders WHERE customer_email = ?
 *   findByStatus         →  SELECT * FROM orders WHERE status = ?
 */
@Repository
public interface OrderRepository extends JpaRepository<Order, String> {

    List<Order> findByCustomerEmail(String email);

    List<Order> findByStatus(OrderStatus status);
}
