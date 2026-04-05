package com.example.notificationservice.consumer;

import com.example.notificationservice.event.OrderPlacedEvent;
import com.example.notificationservice.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer — listens to "order-placed-topic" and hands events to NotificationService.
 *
 * @KafkaListener EXPLAINED:
 *
 *   topics    → which topic to subscribe to (matches order-service's topic name exactly)
 *   groupId   → read from application.yml — all instances share "notification-group"
 *   containerFactory → the bean from KafkaConsumerConfig that controls thread concurrency
 *
 * METHOD PARAMETERS — Spring injects all of these automatically:
 *
 *   ConsumerRecord<String, OrderPlacedEvent>
 *     The raw Kafka record. Contains the key (orderId), value (the event),
 *     partition number, offset, and timestamp.
 *
 *   @Header(KafkaHeaders.RECEIVED_TOPIC)    → which topic the message came from
 *   @Header(KafkaHeaders.RECEIVED_PARTITION)→ which partition (0, 1, or 2)
 *   @Header(KafkaHeaders.OFFSET)            → position in the partition (0, 1, 2, ...)
 *
 * WHAT IS AN OFFSET?
 *   Every message in a partition has a sequential number called an offset.
 *   Kafka tracks which offset each consumer group has read up to.
 *   If this service crashes at offset 5, when it restarts it asks Kafka:
 *   "what's the last offset I committed?" and resumes from offset 5.
 *   This is how Kafka guarantees no messages are lost across restarts.
 *
 * ERROR HANDLING:
 *   If notificationService.processOrderPlacedEvent() throws an exception,
 *   the error is caught here, logged, and the message is SKIPPED (not retried).
 *   In production you'd configure a Dead Letter Topic (DLT) to park failed
 *   messages for manual inspection instead of silently dropping them.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final NotificationService notificationService;

    @KafkaListener(
            topics = "${kafka.topic.order-placed}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderPlacedEvent(
            ConsumerRecord<String, OrderPlacedEvent> record,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        OrderPlacedEvent event = record.value();

        log.info("─────────────────────────────────────────────────");
        log.info("Received event from Kafka");
        log.info("  Topic     : {}", topic);
        log.info("  Partition : {}", partition);
        log.info("  Offset    : {}", offset);
        log.info("  Key       : {}", record.key());
        log.info("  OrderId   : {}", event.getOrderId());
        log.info("  Customer  : {}", event.getCustomerEmail());
        log.info("─────────────────────────────────────────────────");

        try {
            notificationService.processOrderPlacedEvent(event);
        } catch (Exception e) {
            log.error("Error processing event at partition={} offset={} | error={}",
                    partition, offset, e.getMessage(), e);
            // In production: send to Dead Letter Topic instead of swallowing the error
        }
    }
}
