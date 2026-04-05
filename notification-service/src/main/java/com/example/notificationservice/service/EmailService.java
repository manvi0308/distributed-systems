package com.example.notificationservice.service;

import com.example.notificationservice.event.OrderPlacedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Simulates sending an email notification.
 *
 * In this project we log the email content instead of sending a real one.
 * This keeps the setup completely free — no SMTP server, no email account needed.
 *
 * To make this send real emails you would:
 *   1. Add spring-boot-starter-mail to pom.xml
 *   2. Configure spring.mail.host/port/username/password in application.yml
 *   3. Inject JavaMailSender and call mailSender.send(...)
 *
 * The rest of the code (NotificationService, Consumer) would stay exactly the same —
 * that's the benefit of separating concerns into different classes.
 */
@Slf4j
@Service
public class EmailService {

    /**
     * Sends an order confirmation email to the customer.
     * Currently simulated via log output.
     */
    public void sendOrderConfirmation(OrderPlacedEvent event) {
        log.info("==================================================");
        log.info("           ORDER CONFIRMATION EMAIL               ");
        log.info("==================================================");
        log.info("  TO      : {}", event.getCustomerEmail());
        log.info("  SUBJECT : Order Confirmed - #{}", event.getOrderId());
        log.info("--------------------------------------------------");
        log.info("  Dear {},", event.getCustomerName());
        log.info("  Your order has been successfully placed!");
        log.info("");
        log.info("  Order Details:");
        log.info("    Order ID  : {}", event.getOrderId());
        log.info("    Product   : {}", event.getProductName());
        log.info("    Quantity  : {}", event.getQuantity());
        log.info("    Total     : ${}", String.format("%.2f", event.getTotalAmount()));
        log.info("    Status    : {}", event.getStatus());
        log.info("    Placed At : {}", event.getPlacedAt());
        log.info("");
        log.info("  Thank you for your purchase!");
        log.info("==================================================");
    }

    /**
     * Sends a failure notification if order processing encounters an error.
     */
    public void sendOrderFailureAlert(String orderId, String reason) {
        log.warn("==================================================");
        log.warn("           ORDER FAILURE ALERT EMAIL              ");
        log.warn("==================================================");
        log.warn("  Order ID : {}", orderId);
        log.warn("  Reason   : {}", reason);
        log.warn("  Action   : Please review and retry the order.");
        log.warn("==================================================");
    }
}
