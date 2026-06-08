package org.example.consumer;

import org.example.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;

/**
 * The CONSUMER side. @KafkaListener runs a background thread that polls the
 * broker, deserializes each record back into an OrderEvent, and calls this
 * method once per message.
 *
 * groupId is the most important knob in Kafka consumption:
 *   - Consumers sharing a groupId form a GROUP and SPLIT the partitions
 *     between them (scaling / load-balancing) — each message handled once.
 *   - A DIFFERENT groupId gets its OWN full copy of every message
 *     (fan-out / pub-sub). Add a second listener with another groupId to see it.
 *
 * After this method returns without throwing, Spring COMMITS the offset,
 * meaning "I've processed up to here — don't redeliver on restart."
 */
@Service
public class OrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

    @KafkaListener(topics = "orders", groupId = "orders-service")
    public void consume(OrderEvent event,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("RECV  {} (partition {}, offset {})", event, partition, offset);
        // ... real apps would update a DB, call a service, etc. here ...
    }
}
