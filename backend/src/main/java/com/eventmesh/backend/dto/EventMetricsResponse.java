package com.eventmesh.backend.dto;

public record EventMetricsResponse(
    long totalEvents,
    long processed,
    long retrying,
    long deadLettered,
    long received,
    long pendingOutbox
) {}
