package com.example.notificationservice.service;

import com.example.notificationservice.event.OrderPlacedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Business logic layer for the Notification Service.
 *
 * WHY have this layer between the consumer and EmailService?
 *   The consumer's job is purely Kafka mechanics (receive, ack, handle errors).
 *   This service's job is business logic — deciding WHAT to do with the event.
 *
 *   Tomorrow if you need to also send an SMS, push notification, or call an
 *   external API, you add it here. The consumer and EmailService don't change.
 *   This separation is called the Single Responsibility Principle.
 *
 * In a real system this is also where you would:
 *   - Check user notification preferences (opt-out logic)
 *   - Persist the notification record to a database
 *   - Integrate with a third-party service (SendGrid, Twilio, Firebase)
 *   - Apply rate limiting to avoid email spam
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final EmailService emailService;

    /**
     * Processes an order-placed event and dispatches the right notifications.
     */
    public void processOrderPlacedEvent(OrderPlacedEvent event) {
        log.info("Processing notification for orderId={} customer={}",
                event.getOrderId(), event.getCustomerEmail());

        try {
            // Future extension point:
            // if (userPreferenceService.wantsSms(event.getCustomerEmail())) { ... }
            // if (userPreferenceService.wantsPush(event.getCustomerEmail())) { ... }

            emailService.sendOrderConfirmation(event);

            log.info("Notification processed successfully for orderId={}", event.getOrderId());

        } catch (Exception e) {
            log.error("Failed to process notification for orderId={} | error={}",
                    event.getOrderId(), e.getMessage(), e);
            throw e; // rethrow so the consumer can handle retry / dead-letter logic
        }
    }
}
