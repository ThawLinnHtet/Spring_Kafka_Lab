package com.example.Spring.Kafka.producer;

import com.example.Spring.Kafka.event.OrderCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderEventProducer {

    private static final Logger log =
            LoggerFactory.getLogger(OrderEventProducer.class);

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;
    private final String orderCreatedTopic;

    public OrderEventProducer(
            KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate,
            @Value("${app.kafka.topics.order-created}")
            String orderCreatedTopic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.orderCreatedTopic = orderCreatedTopic;
    }

    public void publish(OrderCreatedEvent event) {
        String messageKey = event.orderId().toString();

        kafkaTemplate
                .send(orderCreatedTopic, messageKey, event)
                .whenComplete((result, exception) -> {
                    if (exception != null) {
                        log.error(
                                "Failed to publish order-created event. eventId={}, orderId={}",
                                event.eventId(),
                                event.orderId(),
                                exception
                        );
                        return;
                    }

                    var metadata = result.getRecordMetadata();

                    log.info(
                            "Published order-created event. eventId={}, key={}, topic={}, partition={}, offset={}",
                            event.eventId(),
                            messageKey,
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset()
                    );
                });
    }
}
