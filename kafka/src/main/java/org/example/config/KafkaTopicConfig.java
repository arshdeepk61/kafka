package org.example.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Creates the topic on startup so we don't rely on broker auto-creation.
 *
 * A TOPIC is a named log (like a table name). PARTITIONS are the shards of
 * that log that give Kafka its parallelism: with 3 partitions, up to 3
 * consumers in a group can read at once. REPLICAS are redundant copies on
 * other brokers — we have only one broker locally, so the factor must be 1.
 *
 * Spring sees any NewTopic @Bean and asks the broker to create it (if absent).
 */
@Configuration
public class KafkaTopicConfig {

    public static final String ORDERS_TOPIC = "orders";

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(ORDERS_TOPIC)
                .partitions(3)        // try 3 → enables 3-way parallel consumption
                .replicas(1)          // single-node dev cluster; MUST be 1 here
                .build();
    }
}
