package com.example.Spring.Kafka.consumer;

import com.example.Spring.Kafka.event.OrderCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.stereotype.Service;

@Service
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    @Value("${app.kafka.simulate-failure}")
    private boolean simulateFailure;

    @RetryableTopic(
            attempts = "${app.kafka.retry.attempts}",
            backOff = @BackOff(
                    delayString = "${app.kafka.retry.delay}",
                    multiplierString = "${app.kafka.retry.multiplier}"
            ),
            autoCreateTopics = "true",
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(
            topics = "${app.kafka.topics.order-created}",
            groupId = "${app.kafka.consumer-groups.notification}"
    )
    public void consume(OrderCreatedEvent event) {
        log.info(
                "Notification consumer received event. orderId={}, customerId={}, amount={}",
                event.orderId(),
                event.customerId(),
                event.amount()
        );

        if (simulateFailure) {
            log.warn("Simulating processing failure for order {}", event.orderId());
            throw new RuntimeException("Simulated processing failure for order " + event.orderId());
        }

        log.info("Email notification sent to customer={}", event.customerId());
    }

    @DltHandler
    public void handleDlt(OrderCreatedEvent event) {
        log.error(
                "DLT received event. orderId={}, customerId={}, amount={}",
                event.orderId(),
                event.customerId(),
                event.amount()
        );
    }
}
