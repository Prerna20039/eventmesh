package com.eventmesh.backend.service;

import com.eventmesh.backend.dto.EventRequest;
import com.eventmesh.backend.dto.EventResponse;
import com.eventmesh.backend.entity.Event;
import com.eventmesh.backend.entity.OutboxEvent;
import com.eventmesh.backend.repository.EventRepository;
import com.eventmesh.backend.repository.OutboxEventRepository;
import tools.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class EventIngestionService {

    private final EventRepository eventRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    @Transactional
    public EventResponse ingestEvent(EventRequest request) {
        String redisKey = "idempotency:" + request.idempotencyKey();

        // 1. Fast Idempotency Check in Redis
        String cachedEventId = redisTemplate.opsForValue().get(redisKey);
        if (cachedEventId != null) {
            return new EventResponse(UUID.fromString(cachedEventId), "DUPLICATE", "Event already accepted (cached)");
        }

        // 2. Fallback DB Idempotency Check (Source of Truth)
        var existing = eventRepository.findByIdempotencyKey(request.idempotencyKey());
        if (existing.isPresent()) {
            redisTemplate.opsForValue().set(redisKey, existing.get().getEventId().toString(), Duration.ofHours(24));
            return new EventResponse(existing.get().getEventId(), "DUPLICATE", "Event already accepted");
        }

        // 3. Prepare Event & Outbox Record
        UUID eventId = UUID.randomUUID();
        String topic = resolveTopic(request.eventType());
        String payloadJson = serializePayload(request.payload());
        OffsetDateTime now = OffsetDateTime.now();

        Event event = Event.builder()
                .eventId(eventId)
                .idempotencyKey(request.idempotencyKey())
                .eventType(request.eventType())
                .topic(topic)
                .sourceService(request.sourceService())
                .payload(payloadJson)
                .status("RECEIVED")
                .createdAt(now)
                .updatedAt(now)
                .build();

        OutboxEvent outbox = OutboxEvent.builder()
                .outboxId(UUID.randomUUID())
                .eventId(eventId)
                .topic(topic)
                .partitionKey(eventId.toString())
                .payload(payloadJson)
                .status("PENDING")
                .retryCount(0)
                .createdAt(now)
                .build();

        // 4. Atomic Save (Transactional Outbox Pattern)
        eventRepository.save(event);
        outboxEventRepository.save(outbox);

        // 5. Cache Idempotency Key in Redis (24h TTL)
        redisTemplate.opsForValue().set(redisKey, eventId.toString(), Duration.ofHours(24));

        return new EventResponse(eventId, "RECEIVED", "Event accepted for asynchronous processing");
    }

    private String resolveTopic(String eventType) {
        String upper = eventType.toUpperCase();
        if (upper.startsWith("ORDER")) return "order-events";
        if (upper.startsWith("PAYMENT")) return "payment-events";
        return "notification-events";
    }

    private String serializePayload(Object payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid JSON payload", e);
        }
    }
        @Transactional
    public EventResponse replayEvent(UUID eventId) {
        Event event = eventRepository.findById(eventId)
                .orElseThrow(() -> new IllegalArgumentException("Event not found: " + eventId));

        OffsetDateTime now = OffsetDateTime.now();

        // Remove simulated failure flag if present, so replay succeeds during testing
        String cleanPayload = event.getPayload().replaceAll("\"simulateFailure\"\\s*:\\s*true", "\"simulateFailure\":false");

        event.setPayload(cleanPayload);
        event.setStatus("REPLAYED");
        event.setUpdatedAt(now);
        eventRepository.save(event);

        OutboxEvent outbox = OutboxEvent.builder()
                .outboxId(UUID.randomUUID())
                .eventId(event.getEventId())
                .topic(event.getTopic())
                .partitionKey(event.getEventId().toString())
                .payload(cleanPayload)
                .status("PENDING")
                .retryCount(0)
                .createdAt(now)
                .build();

        outboxEventRepository.save(outbox);

        return new EventResponse(event.getEventId(), "REPLAYED", "Event queued for replay via Outbox");
    }

}
