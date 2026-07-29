package com.example.Spring.Kafka.repository;

import com.example.Spring.Kafka.model.AnalyticsProjection;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface AnalyticsProjectionRepository extends JpaRepository<AnalyticsProjection, UUID> {

    long countByEventId(UUID eventId);
}
