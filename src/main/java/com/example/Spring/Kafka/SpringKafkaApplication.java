package com.example.Spring.Kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.TimeZone;

@SpringBootApplication
@EnableScheduling
public class SpringKafkaApplication {

	public static void main(String[] args) {
		// PostgreSQL does not recognize the legacy Windows timezone name Asia/Rangoon.
		TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
		SpringApplication.run(SpringKafkaApplication.class, args);
	}

}
