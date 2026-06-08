package org.example.producer;

import org.example.config.KafkaTopicConfig;
import org.example.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * The PRODUCER side: turns a Java object into a Kafka record and sends it.
 *
 * KafkaTemplate is Spring's "JdbcTemplate for Kafka" — auto-configured from
 * application.yml. send(topic, key, value) does three things under the hood:
 *   1. serialize key + value to bytes (StringSerializer / JsonSerializer),
 *   2. pick a PARTITION (hash of the key — same key → same partition → order),
 *   3. batch + ship to the broker, which APPENDS it to the partition's log
 *      and hands back the OFFSET (the record's position in that log).
 */
@Service
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public OrderProducer(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(OrderEvent event) {
        // Using orderId as the KEY keeps all events for one order on one
        // partition, so the consumer reads them in the exact order produced.
        CompletableFuture<SendResult<String, OrderEvent>> future =
                kafkaTemplate.send(KafkaTopicConfig.ORDERS_TOPIC, event.orderId(), event);

        // send() is ASYNC and returns immediately. The callback runs once the
        // broker acknowledges (or fails). Never assume "sent" == "delivered".
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                var md = result.getRecordMetadata();
                log.info("SENT  {} -> partition {} offset {}", event, md.partition(), md.offset());
            } else {
                log.error("FAILED to send {}", event, ex);
            }
        });
    }
}
