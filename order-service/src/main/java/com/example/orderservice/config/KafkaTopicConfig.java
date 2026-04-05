package com.example.orderservice.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Creates Kafka topics programmatically at application startup.
 *
 * Without this, you'd need to run kafka-topics.sh manually.
 * Spring detects @Bean methods returning NewTopic and creates them via the Admin API.
 *
 * partitions(3): allows 3 consumers to read in parallel
 * replicas(1):   fine for local dev; use 3 in production for fault tolerance
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${kafka.topic.order-placed}")
    private String orderPlacedTopic;

    @Bean
    public NewTopic orderPlacedTopic() {
        return TopicBuilder.name(orderPlacedTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
