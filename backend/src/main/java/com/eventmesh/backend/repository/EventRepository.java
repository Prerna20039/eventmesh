package com.eventmesh.backend.repository;

import com.eventmesh.backend.entity.Event;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface EventRepository extends JpaRepository<Event, UUID> {
    Optional<Event> findByIdempotencyKey(String idempotencyKey);
    List<Event> findAllByOrderByCreatedAtDesc();
    List<Event> findByStatusOrderByCreatedAtDesc(String status);
    long countByStatus(String status);
}
