package com.example.Spring.Kafka.service;

import com.example.Spring.Kafka.event.OrderCreatedEvent;
import com.example.Spring.Kafka.model.AnalyticsProjection;
import com.example.Spring.Kafka.repository.AnalyticsProjectionRepository;
import com.example.Spring.Kafka.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
public class IdempotentAnalyticsService {

    private static final Logger log = LoggerFactory.getLogger(IdempotentAnalyticsService.class);

    static final String CONSUMER_NAME = "analytics";

    private final ProcessedEventRepository processedEventRepository;
    private final AnalyticsProjectionRepository projectionRepository;

    public IdempotentAnalyticsService(ProcessedEventRepository processedEventRepository,
                                      AnalyticsProjectionRepository projectionRepository) {
        this.processedEventRepository = processedEventRepository;
        this.projectionRepository = projectionRepository;
    }

    @Transactional
    public void process(OrderCreatedEvent event) {
        int inserted = processedEventRepository.tryInsert(CONSUMER_NAME, event.eventId(), Instant.now());
        if (inserted == 0) {
            log.warn("Duplicate event skipped. eventId={}, orderId={}",
                    event.eventId(), event.orderId());
            return;
        }

        AnalyticsProjection projection = new AnalyticsProjection(
                UUID.randomUUID(),
                event.eventId(),
                event.orderId(),
                event.customerId(),
                event.amount(),
                event.occurredAt(),
                Instant.now()
        );
        projectionRepository.save(projection);

        log.info("Analytics projection created for order {}. eventId={}",
                event.orderId(), event.eventId());
    }
}
