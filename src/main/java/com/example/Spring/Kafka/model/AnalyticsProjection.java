package com.example.Spring.Kafka.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "analytics_projections")
public class AnalyticsProjection {

    @Id
    private UUID id;

    @Column(nullable = false, unique = true)
    private UUID eventId;

    @Column(nullable = false)
    private UUID orderId;

    @Column(nullable = false)
    private String customerId;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false)
    private Instant orderCreatedAt;

    @Column(nullable = false)
    private Instant processedAt;

    public AnalyticsProjection() {}

    public AnalyticsProjection(UUID id, UUID eventId, UUID orderId,
                                String customerId, BigDecimal amount,
                                Instant orderCreatedAt, Instant processedAt) {
        this.id = id;
        this.eventId = eventId;
        this.orderId = orderId;
        this.customerId = customerId;
        this.amount = amount;
        this.orderCreatedAt = orderCreatedAt;
        this.processedAt = processedAt;
    }

    public UUID getId() { return id; }
    public UUID getEventId() { return eventId; }
    public UUID getOrderId() { return orderId; }
    public String getCustomerId() { return customerId; }
    public BigDecimal getAmount() { return amount; }
    public Instant getOrderCreatedAt() { return orderCreatedAt; }
    public Instant getProcessedAt() { return processedAt; }
}
