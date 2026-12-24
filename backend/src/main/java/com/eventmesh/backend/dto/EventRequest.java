package com.eventmesh.backend.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.Map;

public record EventRequest(
    @NotBlank String idempotencyKey,
    @NotBlank String eventType,      // e.g., ORDER_CREATED, PAYMENT_COMPLETED, NOTIFICATION_SEND
    @NotBlank String sourceService,
    @NotNull Map<String, Object> payload
) {}
