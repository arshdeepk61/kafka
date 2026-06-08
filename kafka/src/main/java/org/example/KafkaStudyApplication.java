package org.example;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point. {@code @SpringBootApplication} turns on auto-configuration:
 * because spring-kafka is on the classpath and application.yml has Kafka
 * settings, Spring builds a KafkaTemplate and the listener machinery for us.
 */
@SpringBootApplication
public class KafkaStudyApplication {
    public static void main(String[] args) {
        SpringApplication.run(KafkaStudyApplication.class, args);
    }
}
