package com.example.Spring.Kafka;

import com.example.Spring.Kafka.event.OrderCreatedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.StreamSupport;

import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = { "order-created", "order-created-dlt" }
)
@Testcontainers
@TestPropertySource(properties = {
        "app.kafka.simulate-failure=true",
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
class SpringKafkaApplicationTests {

    @Autowired
    private KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    @Value("${app.kafka.topics.order-created}")
    private String orderCreatedTopic;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Test
    void contextLoads() {
    }

    @Test
    void testRetryAndDlt() throws Exception {
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "customer-123",
                new BigDecimal("99.99"),
                Instant.now()
        );

        kafkaTemplate
                .send(orderCreatedTopic, event.orderId().toString(), event)
                .get(10, TimeUnit.SECONDS);

        Thread.sleep(10_000);

        var consumerProps = new java.util.HashMap<String, Object>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-test-group");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
        consumerProps.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, OrderCreatedEvent.class.getName());
        consumerProps.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "*");

        var dltConsumerFactory = new DefaultKafkaConsumerFactory<String, OrderCreatedEvent>(consumerProps);
        var dltConsumer = dltConsumerFactory.createConsumer();
        dltConsumer.subscribe(Collections.singletonList("order-created-dlt"));

        var records = dltConsumer.poll(Duration.ofSeconds(5));
        dltConsumer.close();

        boolean found = StreamSupport.stream(records.records("order-created-dlt").spliterator(), false)
                .anyMatch(record -> record.value().orderId().equals(event.orderId()));

        assertTrue(found, "Message should be in DLT after retries exhausted");
    }
}
