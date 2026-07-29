package com.example.Spring.Kafka.service;

import com.example.Spring.Kafka.event.OrderCreatedEvent;
import com.example.Spring.Kafka.model.OutboxEntry;
import com.example.Spring.Kafka.repository.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Service
public class OutboxPoller {

    private static final Logger log = LoggerFactory.getLogger(OutboxPoller.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final String orderCreatedTopic;

    public OutboxPoller(OutboxRepository outboxRepository,
                        KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate,
                        JsonMapper jsonMapper,
                        @Value("${app.kafka.topics.order-created}") String orderCreatedTopic) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.jsonMapper = jsonMapper;
        this.orderCreatedTopic = orderCreatedTopic;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poller.fixed-delay}")
    public void poll() {
        List<OutboxEntry> entries = outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc();

        for (OutboxEntry entry : entries) {
            try {
                OrderCreatedEvent event = jsonMapper.readValue(entry.getPayload(), OrderCreatedEvent.class);
                String key = event.orderId().toString();

                kafkaTemplate.send(orderCreatedTopic, key, event)
                        .get(10, TimeUnit.SECONDS);

                markPublished(entry);
            } catch (Exception e) {
                log.error("Failed to publish outbox entry. id={}, aggregateId={}",
                        entry.getId(), entry.getAggregateId(), e);
            }
        }
    }

    @Transactional
    public void markPublished(OutboxEntry entry) {
        entry.markPublished(Instant.now());
        outboxRepository.save(entry);
    }
}
