package com.example.Spring.Kafka.repository;

import com.example.Spring.Kafka.model.Order;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface OrderRepository extends JpaRepository<Order, UUID> {
}
