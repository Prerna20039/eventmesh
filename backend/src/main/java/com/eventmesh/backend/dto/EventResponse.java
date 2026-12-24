package com.eventmesh.backend.dto;

import java.util.UUID;

public record EventResponse(
    UUID eventId,
    String status,
    String message
) {}
