package org.example.controller;

import org.example.model.OrderEvent;
import org.example.producer.OrderProducer;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * A tiny REST front door so you can produce messages with curl/Postman:
 *
 *   curl -X POST localhost:8089/orders \
 *        -H "Content-Type: application/json" \
 *        -d '{"orderId":"A1","item":"Coffee","quantity":2}'
 *
 * Watch the app logs: you'll see SENT (producer) then RECV (consumer).
 */
@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderProducer producer;

    public OrderController(OrderProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public String publish(@RequestBody OrderEvent event) {
        producer.send(event);
        return "queued: " + event;
    }
}
