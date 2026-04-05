package com.example.notificationservice.config;

import com.example.notificationservice.event.OrderPlacedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Configures how this service reads messages from Kafka.
 *
 * KEY CONCEPTS:
 *
 * ConsumerFactory
 *   A factory that creates Kafka consumer instances with our settings.
 *   Think of it as a blueprint for building consumers.
 *
 * ConcurrentKafkaListenerContainerFactory
 *   The Spring wrapper that manages the consumer threads.
 *   setConcurrency(3) means 3 threads, each reading from 1 partition.
 *   This matches our 3-partition topic for maximum throughput.
 *
 * ErrorHandlingDeserializer
 *   Wraps JsonDeserializer as a safety net.
 *   If a malformed JSON message arrives, instead of crashing the consumer thread,
 *   it catches the error and lets the error handler deal with it gracefully.
 *   Without this, ONE bad message can block the entire partition forever.
 *
 * group-id: notification-group
 *   All instances of this service share the same group.
 *   Kafka assigns each partition to one instance — no duplicate processing.
 */
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Bean
    public ConsumerFactory<String, OrderPlacedEvent> consumerFactory() {
        Map<String, Object> config = new HashMap<>();

        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // ErrorHandlingDeserializer wraps the real deserializer
        // so bad messages don't crash the consumer thread
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ErrorHandlingDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ErrorHandlingDeserializer.class);

        // Tell ErrorHandlingDeserializer what the real deserializers are
        config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS,
                StringDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS,
                JsonDeserializer.class);

        // Whitelist the package Jackson is allowed to deserialize into
        config.put(JsonDeserializer.TRUSTED_PACKAGES,
                "com.example.notificationservice.event");
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE,
                "com.example.notificationservice.event.OrderPlacedEvent");

        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderPlacedEvent>
    kafkaListenerContainerFactory() {

        ConcurrentKafkaListenerContainerFactory<String, OrderPlacedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory());

        // 3 concurrent threads = 1 thread per partition
        // Matches the 3 partitions defined in order-service's KafkaTopicConfig
        factory.setConcurrency(3);

        return factory;
    }
}
