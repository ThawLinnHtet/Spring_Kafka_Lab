package com.example.Spring.Kafka.repository;

import com.example.Spring.Kafka.model.OutboxEntry;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface OutboxRepository extends JpaRepository<OutboxEntry, UUID> {

    List<OutboxEntry> findByPublishedAtIsNullOrderByCreatedAtAsc();
}
