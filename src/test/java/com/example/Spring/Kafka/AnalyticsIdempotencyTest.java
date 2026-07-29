package com.example.Spring.Kafka;

import com.example.Spring.Kafka.event.OrderCreatedEvent;
import com.example.Spring.Kafka.repository.AnalyticsProjectionRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = { "order-created", "order-created-dlt" }
)
@Testcontainers
@TestPropertySource(properties = {
        "app.kafka.simulate-failure=false",
        "app.kafka.retry.attempts=3",
        "app.kafka.retry.delay=1000",
        "app.kafka.retry.multiplier=1.0",
        "spring.kafka.consumer.auto-offset-reset=earliest",
        "app.outbox.poller.fixed-delay=999999999",
        "spring.jpa.hibernate.ddl-auto=update",
        "spring.flyway.enabled=false",
        "spring.datasource.url=jdbc:tc:postgresql:16:///testdb",
        "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
        "spring.datasource.username=test",
        "spring.datasource.password=test",
        "spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect"
})
class AnalyticsIdempotencyTest {

    @Autowired
    private KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    @Autowired
    private AnalyticsProjectionRepository projectionRepository;

    @Value("${app.kafka.topics.order-created}")
    private String orderCreatedTopic;

    @Test
    void testProcessesEventIdempotently() throws Exception {
        UUID eventId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                eventId,
                UUID.randomUUID(),
                "customer-001",
                new BigDecimal("49.99"),
                Instant.now()
        );

        kafkaTemplate
                .send(orderCreatedTopic, event.orderId().toString(), event)
                .get(10, TimeUnit.SECONDS);

        awaitUntil(() -> projectionRepository.countByEventId(eventId) == 1);

        kafkaTemplate
                .send(orderCreatedTopic, event.orderId().toString(), event)
                .get(10, TimeUnit.SECONDS);

        Thread.sleep(3000);

        assertEquals(1, projectionRepository.countByEventId(eventId),
                "Only one projection row should exist despite duplicate publication");
    }

    private static void awaitUntil(Supplier<Boolean> condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.get()) return;
            Thread.sleep(300);
        }
        throw new AssertionError("Condition not met within timeout");
    }
}
