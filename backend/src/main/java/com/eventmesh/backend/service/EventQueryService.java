package com.eventmesh.backend.service;

import com.eventmesh.backend.dto.EventMetricsResponse;
import com.eventmesh.backend.entity.Event;
import com.eventmesh.backend.repository.EventRepository;
import com.eventmesh.backend.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
public class EventQueryService {

    private final EventRepository eventRepository;
    private final OutboxEventRepository outboxEventRepository;

    public List<Event> getEvents(String status) {
        if (status != null && !status.isBlank()) {
            return eventRepository.findByStatusOrderByCreatedAtDesc(status.toUpperCase());
        }
        return eventRepository.findAllByOrderByCreatedAtDesc();
    }

    public EventMetricsResponse getMetrics() {
        return new EventMetricsResponse(
            eventRepository.count(),
            eventRepository.countByStatus("PROCESSED"),
            eventRepository.countByStatus("RETRYING"),
            eventRepository.countByStatus("DEAD_LETTERED"),
            eventRepository.countByStatus("RECEIVED"),
            outboxEventRepository.countByStatus("PENDING")
        );
    }
}
