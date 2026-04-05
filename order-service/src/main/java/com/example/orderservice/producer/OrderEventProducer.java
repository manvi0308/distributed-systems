package com.example.orderservice.producer;

import com.example.orderservice.event.OrderPlacedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Responsible for publishing events to Kafka.
 *
 * @Slf4j      → adds a 'log' field automatically (Lombok)
 * @Component  → Spring manages this as a bean (injectable)
 *
 * kafkaTemplate.send(topic, key, value):
 *   topic  → where to publish ("order-placed-topic")
 *   key    → orderId — Kafka uses this to decide which partition gets the message.
 *            All events for the same orderId always go to the same partition,
 *            guaranteeing ordering for that order.
 *   value  → the event object — JsonSerializer turns it into JSON automatically
 *
 * The send is ASYNC — kafkaTemplate.send() returns a CompletableFuture immediately.
 * The caller (OrderService) does NOT block waiting for Kafka's confirmation.
 * whenComplete() runs in the background to log success or failure.
 *
 * This is why the HTTP response goes back to the client before the notification
 * is sent — the order is saved and the event is fired, then the response returns.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topic.order-placed}")
    private String orderPlacedTopic;

    public void publishOrderPlacedEvent(OrderPlacedEvent event) {
        log.info("Publishing OrderPlacedEvent for orderId={} to topic={}",
                event.getOrderId(), orderPlacedTopic);

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(orderPlacedTopic, event.getOrderId(), event);

        future.whenComplete((result, exception) -> {
            if (exception == null) {
                log.info("Event published successfully | orderId={} partition={} offset={}",
                        event.getOrderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to publish event for orderId={} | error={}",
                        event.getOrderId(), exception.getMessage(), exception);
            }
        });
    }
}
