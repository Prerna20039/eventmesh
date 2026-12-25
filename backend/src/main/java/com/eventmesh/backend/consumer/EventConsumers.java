package com.eventmesh.backend.consumer;

import com.eventmesh.backend.entity.Event;
import com.eventmesh.backend.repository.EventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class EventConsumers {

    private static final int MAX_RETRIES = 3;
    private static final String HEADER_RETRY_COUNT = "X-Retry-Count";
    private static final String HEADER_ORIGINAL_TOPIC = "X-Original-Topic";

    private final EventRepository eventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @KafkaListener(topics = "order-events", groupId = "order-group", concurrency = "3")
    public void consumeOrderEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        processEvent(record, "order-group", ack);
    }

    @KafkaListener(topics = "payment-events", groupId = "payment-group", concurrency = "3")
    public void consumePaymentEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        processEvent(record, "payment-group", ack);
    }

    @KafkaListener(topics = "notification-events", groupId = "notification-group", concurrency = "3")
    public void consumeNotificationEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        processEvent(record, "notification-group", ack);
    }

    @KafkaListener(topics = "retry-events", groupId = "retry-group", concurrency = "3")
    public void consumeRetryEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        int retryCount = getRetryCount(record);
        String originalTopic = getHeaderValue(record, HEADER_ORIGINAL_TOPIC, "order-events");

        // Exponential Backoff: 2s -> 4s -> 8s
        long backoffMs = (long) Math.pow(2, retryCount) * 1000L;
        log.warn("[retry-group] Waiting {}ms before retry #{} for event {}", backoffMs, retryCount, record.key());

        try {
            Thread.sleep(backoffMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // Route back to original topic with updated retry header
        ProducerRecord<String, String> retryRecord = new ProducerRecord<>(originalTopic, record.key(), record.value());
        retryRecord.headers().add(HEADER_RETRY_COUNT, String.valueOf(retryCount).getBytes(StandardCharsets.UTF_8));
        retryRecord.headers().add(HEADER_ORIGINAL_TOPIC, originalTopic.getBytes(StandardCharsets.UTF_8));

        kafkaTemplate.send(retryRecord);
        ack.acknowledge();
        log.info("[retry-group] Re-routed event {} back to topic {}", record.key(), originalTopic);
    }

    @Transactional
    protected void processEvent(ConsumerRecord<String, String> record, String consumerGroup, Acknowledgment ack) {
        UUID eventId = UUID.fromString(record.key());
        String payload = record.value();
        int retryCount = getRetryCount(record);

        log.info("[{}] Received event {} (attempt #{}) from topic {}",
                consumerGroup, eventId, retryCount + 1, record.topic());

        Event event = eventRepository.findById(eventId).orElse(null);
        if (event == null) {
            ack.acknowledge();
            return;
        }

        if ("PROCESSED".equals(event.getStatus())) {
            log.info("[{}] Event {} already PROCESSED. Skipping.", consumerGroup, eventId);
            ack.acknowledge();
            return;
        }

        try {
            // Simulate failure for testing Retry & DLQ
            if (payload != null && payload.replace(" ", "").contains("\"simulateFailure\":true")) {
                throw new RuntimeException("Simulated downstream service failure!");
            }


            // Business logic success
            event.setStatus("PROCESSED");
            event.setUpdatedAt(OffsetDateTime.now());
            eventRepository.save(event);

            ack.acknowledge();
            log.info("[{}] Successfully PROCESSED event {}", consumerGroup, eventId);

        } catch (Exception ex) {
            handleFailure(record, event, retryCount, ex.getMessage());
            ack.acknowledge(); // Commit current offset so consumer doesn't get stuck in infinite loop
        }
    }

    private void handleFailure(ConsumerRecord<String, String> record, Event event, int retryCount, String error) {
        if (retryCount < MAX_RETRIES) {
            int nextRetry = retryCount + 1;
            log.error("Event {} failed (attempt #{}). Sending to retry-events. Reason: {}",
                    event.getEventId(), nextRetry, error);

            event.setStatus("RETRYING");
            event.setUpdatedAt(OffsetDateTime.now());
            eventRepository.save(event);

            ProducerRecord<String, String> retryRecord =
                    new ProducerRecord<>("retry-events", record.key(), record.value());
            retryRecord.headers().add(HEADER_RETRY_COUNT, String.valueOf(nextRetry).getBytes(StandardCharsets.UTF_8));
            retryRecord.headers().add(HEADER_ORIGINAL_TOPIC, record.topic().getBytes(StandardCharsets.UTF_8));

            kafkaTemplate.send(retryRecord);
        } else {
            log.error("Event {} exhausted all {} retries. Moving to dead-letter-events!",
                    event.getEventId(), MAX_RETRIES);

            event.setStatus("DEAD_LETTERED");
            event.setUpdatedAt(OffsetDateTime.now());
            eventRepository.save(event);

            kafkaTemplate.send("dead-letter-events", record.key(), record.value());
        }
    }

    private int getRetryCount(ConsumerRecord<String, String> record) {
        String val = getHeaderValue(record, HEADER_RETRY_COUNT, "0");
        return Integer.parseInt(val);
    }

    private String getHeaderValue(ConsumerRecord<String, String> record, String key, String defaultVal) {
        Header header = record.headers().lastHeader(key);
        return (header != null) ? new String(header.value(), StandardCharsets.UTF_8) : defaultVal;
    }
}
