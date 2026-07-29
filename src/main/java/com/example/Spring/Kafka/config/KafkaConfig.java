package com.example.Spring.Kafka.config;

import com.example.Spring.Kafka.event.OrderCreatedEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import tools.jackson.databind.json.JsonMapper;

@Configuration
public class KafkaConfig {

    private final KafkaProperties properties;

    private final String orderCreatedTopic;
    private final String orderCreatedDltTopic;
    private final int orderCreatedPartitions;

    public KafkaConfig(KafkaProperties properties,
                       @Value("${app.kafka.topics.order-created}") String orderCreatedTopic,
                       @Value("${app.kafka.topics.order-created-dlt}") String orderCreatedDltTopic,
                       @Value("${app.kafka.topics.order-created-partitions}") int orderCreatedPartitions) {
        this.properties = properties;
        this.orderCreatedTopic = orderCreatedTopic;
        this.orderCreatedDltTopic = orderCreatedDltTopic;
        this.orderCreatedPartitions = orderCreatedPartitions;
    }

    @Bean
    public NewTopic orderCreatedTopic() {
        return TopicBuilder.name(orderCreatedTopic)
                .partitions(orderCreatedPartitions)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orderCreatedDltTopic() {
        return TopicBuilder.name(orderCreatedDltTopic)
                .partitions(orderCreatedPartitions)
                .replicas(1)
                .build();
    }

    @Bean
    public ProducerFactory<String, OrderCreatedEvent> producerFactory(JsonMapper jsonMapper) {
        var factory = new DefaultKafkaProducerFactory<String, OrderCreatedEvent>(
                properties.buildProducerProperties()
        );
        factory.setValueSerializer(new JacksonJsonSerializer<>(jsonMapper));
        return factory;
    }

    @Bean
    public KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate(
            ProducerFactory<String, OrderCreatedEvent> producerFactory
    ) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public ConsumerFactory<String, OrderCreatedEvent> consumerFactory(JsonMapper jsonMapper) {
        var factory = new DefaultKafkaConsumerFactory<String, OrderCreatedEvent>(
                properties.buildConsumerProperties()
        );
        factory.setValueDeserializer(
                new JacksonJsonDeserializer<>(OrderCreatedEvent.class, jsonMapper).ignoreTypeHeaders()
        );
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderCreatedEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, OrderCreatedEvent> consumerFactory
    ) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, OrderCreatedEvent>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        return factory;
    }
}
