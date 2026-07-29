package com.example.Spring.Kafka.consumer;

import com.example.Spring.Kafka.event.OrderCreatedEvent;
import com.example.Spring.Kafka.service.IdempotentAnalyticsService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class AnalyticsConsumer {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsConsumer.class);

    private final IdempotentAnalyticsService analyticsService;

    public AnalyticsConsumer(IdempotentAnalyticsService analyticsService) {
        this.analyticsService = analyticsService;
    }

    @KafkaListener(
            topics = "${app.kafka.topics.order-created}",
            groupId = "${app.kafka.consumer-groups.analytics}"
    )
    public void consume(OrderCreatedEvent event) {
        log.info("Analytics consumer received event. eventId={}, orderId={}",
                event.eventId(), event.orderId());
        analyticsService.process(event);
    }
}
