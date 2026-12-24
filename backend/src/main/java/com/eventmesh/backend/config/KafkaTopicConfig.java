package com.eventmesh.backend.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name("order-events").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentEventsTopic() {
        return TopicBuilder.name("payment-events").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic notificationEventsTopic() {
        return TopicBuilder.name("notification-events").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic retryEventsTopic() {
        return TopicBuilder.name("retry-events").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic deadLetterEventsTopic() {
        return TopicBuilder.name("dead-letter-events").partitions(3).replicas(1).build();
    }
}
