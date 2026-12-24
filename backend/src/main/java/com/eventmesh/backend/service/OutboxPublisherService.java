package com.eventmesh.backend.service;

import com.eventmesh.backend.entity.OutboxEvent;
import com.eventmesh.backend.repository.EventRepository;
import com.eventmesh.backend.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class OutboxPublisherService {

    private final OutboxEventRepository outboxEventRepository;
    private final EventRepository eventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelay = 2000)
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> pendingEvents = outboxEventRepository.findPendingEventsForPublish(50);
        if (pendingEvents.isEmpty()) {
            return;
        }

        for (OutboxEvent outbox : pendingEvents) {
            try {
                // Synchronous .get() ensures Kafka broker acknowledged before marking PUBLISHED
                kafkaTemplate.send(outbox.getTopic(), outbox.getPartitionKey(), outbox.getPayload()).get();

                OffsetDateTime now = OffsetDateTime.now();
                outbox.setStatus("PUBLISHED");
                outbox.setPublishedAt(now);
                outboxEventRepository.save(outbox);

                eventRepository.findById(outbox.getEventId()).ifPresent(event -> {
                    event.setStatus("PUBLISHED");
                    event.setUpdatedAt(now);
                    eventRepository.save(event);
                });

                log.info("Published event {} to Kafka topic {}", outbox.getEventId(), outbox.getTopic());
            } catch (Exception e) {
                outbox.setRetryCount(outbox.getRetryCount() + 1);
                outboxEventRepository.save(outbox);
                log.error("Failed to publish event {} to Kafka: {}", outbox.getEventId(), e.getMessage());
            }
        }
    }
}
