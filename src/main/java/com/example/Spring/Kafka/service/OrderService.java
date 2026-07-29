package com.example.Spring.Kafka.service;

import com.example.Spring.Kafka.dto.CreateOrderRequest;
import com.example.Spring.Kafka.event.OrderCreatedEvent;
import com.example.Spring.Kafka.model.Order;
import com.example.Spring.Kafka.model.OutboxEntry;
import com.example.Spring.Kafka.repository.OrderRepository;
import com.example.Spring.Kafka.repository.OutboxRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.UUID;

@Service
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final JsonMapper jsonMapper;

    public OrderService(OrderRepository orderRepository,
                        OutboxRepository outboxRepository,
                        JsonMapper jsonMapper) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.jsonMapper = jsonMapper;
    }

    @Transactional
    public OrderCreatedEvent createOrder(CreateOrderRequest request) {
        UUID orderId = UUID.randomUUID();

        Order order = new Order(orderId, request.customerId(), request.amount(), Instant.now());
        orderRepository.save(order);

        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(),
                orderId,
                request.customerId(),
                request.amount(),
                Instant.now()
        );

        String payload;
        try {
            payload = jsonMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize event", e);
        }

        OutboxEntry entry = new OutboxEntry(
                UUID.randomUUID(),
                orderId,
                "Order",
                "OrderCreatedEvent",
                payload,
                Instant.now()
        );
        outboxRepository.save(entry);

        return event;
    }
}
