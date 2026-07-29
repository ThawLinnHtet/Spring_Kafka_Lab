package com.example.Spring.Kafka.controller;

import com.example.Spring.Kafka.dto.CreateOrderRequest;
import com.example.Spring.Kafka.event.OrderCreatedEvent;
import com.example.Spring.Kafka.service.OrderService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public OrderCreatedEvent createOrder(
            @Valid @RequestBody CreateOrderRequest request
    ) {
        return orderService.createOrder(request);
    }
}
