package com.example.Spring.Kafka.repository;

import com.example.Spring.Kafka.model.ProcessedEvent;
import com.example.Spring.Kafka.model.ProcessedEventId;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.UUID;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, ProcessedEventId> {

    @Modifying
    @Query(value = """
            INSERT INTO processed_events (consumer_name, event_id, processed_at)
            VALUES (:consumerName, :eventId, :processedAt)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int tryInsert(@Param("consumerName") String consumerName,
                  @Param("eventId") UUID eventId,
                  @Param("processedAt") Instant processedAt);
}
