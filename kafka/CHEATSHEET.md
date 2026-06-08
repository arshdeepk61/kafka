# Kafka Cheatsheet

Quick reference. Concepts are explained in depth in the [README](./README.md).

---

## Core concepts in one line each

| Term | One-liner |
|---|---|
| **Broker** | A Kafka server. Several form a **cluster**. |
| **Topic** | A named, append-only log. Producers write, consumers read. |
| **Partition** | A shard of a topic. Unit of parallelism + ordering. |
| **Offset** | A record's line-number inside a partition. |
| **Record** | One message = key + value + timestamp + headers. |
| **Key** | Decides the partition: `hash(key) % partitions`. Same key → same partition → ordered. |
| **Producer** | Writes records to a topic. |
| **Consumer** | Reads records, tracks an offset (bookmark). |
| **Consumer group** | Consumers sharing a `groupId`. Same group splits partitions; different groups each get all messages. |
| **Replica** | A copy of a partition on another broker (fault tolerance). |
| **ISR** | In-Sync Replicas — replicas caught up with the leader. |
| **KRaft** | Modern Kafka's built-in consensus — replaces ZooKeeper. |

---

## The two rules you must memorize

1. **Ordering is per-partition only.** Want order? Give related records the same **key**.
2. **Same `groupId` → load-balance (each msg once). Different `groupId` → fan-out (each gets a copy).**

---

## Delivery semantics

| Mode | Meaning | How |
|---|---|---|
| **At-most-once** | May lose, never duplicate | commit offset *before* processing |
| **At-least-once** | Never lose, may duplicate *(default)* | commit *after* processing → make handlers idempotent |
| **Exactly-once** | No loss, no dup | transactions + idempotent producer (advanced) |

Producer durability knob — `acks`:
`0` = fire & forget (fast, lossy) · `1` = leader only · `all` = all in-sync replicas (safest).

---

## Spring Kafka quick reference

```java
// PRODUCE
kafkaTemplate.send("orders", key, value);     // key picks the partition

// CONSUME
@KafkaListener(topics = "orders", groupId = "orders-service")
public void onMessage(OrderEvent e) { ... }    // one call per record

// CREATE A TOPIC (a @Bean Spring auto-applies on startup)
@Bean NewTopic t() {
    return TopicBuilder.name("orders").partitions(3).replicas(1).build();
}
```

Key `application.yml` settings:

```yaml
spring.kafka.bootstrap-servers: localhost:9092
spring.kafka.producer.acks: all
spring.kafka.consumer.group-id: orders-service
spring.kafka.consumer.auto-offset-reset: earliest   # earliest = from start, latest = only new
```

---

## Docker compose

```bash
docker compose up -d        # start broker + UI
docker compose ps           # check status
docker compose logs -f kafka
docker compose down         # stop
docker compose down -v      # stop + delete all stored messages
```

Kafka UI: **http://localhost:8080**

---

## CLI (run inside the broker container)

Prefix everything with `docker exec -it kafka` to run inside the container.

```bash
# List / describe / create / delete topics
kafka-topics.sh --bootstrap-server localhost:9092 --list
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
kafka-topics.sh --bootstrap-server localhost:9092 --create  --topic orders --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --delete  --topic orders

# Produce from the terminal (type messages, Ctrl+C to stop)
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders

# Consume (--from-beginning replays the whole log)
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group orders-service

# Consumer groups: list, inspect lag, reset offsets
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group orders-service
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group orders-service \
    --reset-offsets --to-earliest --topic orders --execute
```

> **LAG** (in `--describe`) = how many records the group hasn't read yet
> (`log-end-offset − current-offset`). Growing lag = consumers can't keep up.

---

## One full local loop

```bash
docker compose up -d
./mvnw spring-boot:run
curl -X POST localhost:8089/orders -H "Content-Type: application/json" \
     -d '{"orderId":"A1","item":"Coffee","quantity":2}'
# logs: SENT ... -> partition X offset Y   then   RECV ...
```

---

## Gotchas

- **Topic auto-creation** may be off → create topics explicitly (we do, via a `@Bean`).
- **Replication factor > broker count** fails. Single-node dev = factor **1**.
- **Partition count only goes up**, never down. Choose with room to grow.
- **More consumers than partitions** in a group → the extras sit idle.
- **`auto-offset-reset` only applies** when a group has *no* committed offset; it's not a "replay" switch for existing groups (reset offsets via the CLI for that).
- **Deserialization errors** ("poison pills") block a partition — trust your JSON packages and consider an error handler / DLT.
