package com.eventmesh.backend.controller;

import com.eventmesh.backend.dto.EventMetricsResponse;
import com.eventmesh.backend.dto.EventRequest;
import com.eventmesh.backend.dto.EventResponse;
import com.eventmesh.backend.entity.Event;
import com.eventmesh.backend.service.EventIngestionService;
import com.eventmesh.backend.service.EventQueryService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/events")
@RequiredArgsConstructor
public class EventController {

    private final EventIngestionService ingestionService;
    private final EventQueryService queryService;

    @PostMapping
    public ResponseEntity<EventResponse> ingest(@Valid @RequestBody EventRequest request) {
        EventResponse response = ingestionService.ingestEvent(request);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    @PostMapping("/{eventId}/replay")
    public ResponseEntity<EventResponse> replay(@PathVariable UUID eventId) {
        EventResponse response = ingestionService.replayEvent(eventId);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    @GetMapping
    public ResponseEntity<List<Event>> listEvents(@RequestParam(required = false) String status) {
        return ResponseEntity.ok(queryService.getEvents(status));
    }

    @GetMapping("/metrics")
    public ResponseEntity<EventMetricsResponse> getMetrics() {
        return ResponseEntity.ok(queryService.getMetrics());
    }
}
