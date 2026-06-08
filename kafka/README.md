# Apache Kafka — Study Project (for people who've never touched Kafka)

A tiny Spring Boot app that **produces** and **consumes** messages through Kafka,
built to *learn the concepts*, not to ship to production. Every class is heavily
commented; this README explains the ideas behind them from zero.

- **Spring Boot:** 3.5.3 · **Java:** 21 · **App port:** 8089 · **Kafka port:** 9092
- **What it does:** POST an order → producer publishes it to a topic → consumer reads it back.

> New here? Read §1–§6 once, then run §8. The [CHEATSHEET](./CHEATSHEET.md) is your
> day-to-day quick reference.

---

## 1. What even *is* Kafka? (the one-paragraph version)

Imagine a **shared, append-only notebook**. Producers write new lines at the bottom;
they can never edit or delete earlier lines. Consumers each keep a **bookmark** of how
far they've read, and read forward at their own pace. Many different readers can read
the same notebook without interfering. Kafka keeps each line for a while (days), so a
reader who joins late — or crashes and restarts — can still catch up.

That notebook is a **Kafka topic**. That's 80% of Kafka.

**Kafka is NOT** a traditional message queue where a message is deleted once read, and
it is **NOT** a database you run queries against. It's a **distributed, durable, replayable
log** that sits *between* services so they don't have to call each other directly.

---

## 2. Why teams use it (the problem it solves)

Without Kafka, services call each other directly and synchronously:

```
Order ──calls──► Email      Problems:
      ──calls──► Inventory   • Order must KNOW every downstream service
      ──calls──► Analytics   • If Email is down, does the whole order fail?
                             • Adding a 4th consumer = editing Order's code
```

With Kafka, the Order service just writes one event and walks away:

```
Order ──"OrderPlaced"──►  [ orders topic ]  ──► Email
                                            ──► Inventory
                                            ──► Analytics   (add a 5th anytime — Order never changes)
```

This is **decoupling**: producers don't know who consumes, consumers don't know who
produced. You buy **resilience** (Email down? messages wait in the log), **scalability**
(slow consumer? add more instances), and **replayability** (new analytics service can
re-read last week's events).

---

## 3. The vocabulary (learn these 9 words and you can read any Kafka doc)

| Term | The notebook analogy | In this project |
|---|---|---|
| **Broker** | One server holding notebooks | the `kafka` Docker container |
| **Cluster** | A team of brokers sharing the load | just 1 broker here (dev) |
| **Topic** | A named notebook | `orders` |
| **Partition** | One physical sub-notebook of a topic | `orders` has 3 |
| **Offset** | Line number within a partition | logged on every RECV |
| **Producer** | Writes new lines | `OrderProducer` |
| **Consumer** | Reads lines, keeps a bookmark | `OrderConsumer` |
| **Consumer group** | A team sharing one set of bookmarks | `orders-service` |
| **Record** | One line: key + value + timestamp | one `OrderEvent` |

---

## 4. Topics & partitions — where the parallelism comes from

A **topic** is split into **partitions**. A partition is the *real* append-only log;
the topic is just the name over all of them. Each record lands in exactly one partition
and gets a monotonically increasing **offset** (0, 1, 2, …) there.

```
topic "orders"
 ├─ partition 0:  [off0][off1][off2][off3] ←─ new records appended here
 ├─ partition 1:  [off0][off1]
 └─ partition 2:  [off0][off1][off2]
```

Why bother splitting? **Partitions are the unit of parallelism.** One partition can be
read by only one consumer *within a group* at a time. So 3 partitions = up to 3
consumers working in parallel. More partitions → more throughput.

**Ordering rule (important):** Kafka guarantees order **only within a single partition**,
never across the whole topic. Which is why keys matter ↓

---

## 5. Keys — the trick that keeps related events in order

When you produce a record you can attach a **key**. Kafka picks the partition with
`hash(key) % partitionCount`. Same key → same partition → guaranteed order for that key.

This project uses `orderId` as the key:

```
send("orders", key="A1", OrderEvent(A1, Coffee, 2))   → hash("A1") → partition 1
send("orders", key="A1", OrderEvent(A1, Cancel, 0))   → hash("A1") → partition 1  ✅ same, stays after
send("orders", key="B7", OrderEvent(B7, Tea, 1))      → hash("B7") → partition 0
```

All events for order **A1** are read in the order they were produced. Events for **A1**
and **B7** may interleave — and that's fine, they're unrelated.

> No key (`null`)? Kafka spreads records round-robin across partitions for even load,
> but you lose per-key ordering. **Pick a key that represents "things that must stay in order."**

---

## 6. Consumer groups — scaling vs. broadcasting (the part everyone gets wrong)

A **consumer group** is named by `groupId`. The broker tracks one set of bookmarks
(offsets) per group. Two completely different behaviours fall out of this:

**(a) Same group = share the work (load balancing).** Kafka divides the partitions
among the group's members. Each record is processed by exactly **one** member.

```
            partition 0 ─┐
[ orders ]  partition 1 ─┼─► group "orders-service"  { consumer-A, consumer-B, consumer-C }
            partition 2 ─┘        each consumer owns one partition → 3× throughput
```

Run 3 app instances with the same `groupId` and Kafka hands each one a partition. Run a
4th and it sits idle (no spare partition) — proof that **partitions cap your parallelism**.

**(b) Different groups = everyone gets a copy (pub/sub fan-out).** Each group keeps its
own bookmarks, so each group sees **every** message independently.

```
[ orders ] ─► group "email-service"      (reads all messages)
           ─► group "analytics-service"  (also reads all messages, own pace)
```

> **Mantra:** *same group → split the work; different group → get your own copy.*
> To watch fan-out, copy `OrderConsumer`, change only the `groupId`, and you'll see every
> message logged twice.

---

## 7. Offsets & "at-least-once" — what happens on crash/restart

Each consumer group stores its current **offset** per partition (Kafka keeps these in an
internal topic, `__consumer_offsets`). After your listener method returns successfully,
Spring **commits** the offset: "processed up to here."

- Crash *before* commit → on restart you **re-read** the last record → **at-least-once**
  delivery (you may see a message twice). Make your handlers **idempotent**
  (processing the same event twice has the same effect as once).
- `auto-offset-reset: earliest` (our setting) → a *brand-new* group with no saved offset
  starts from the **beginning** of the log. Use `latest` to ignore history and only get
  new messages.

There is no perfect "exactly-once" by default — design for duplicates.

---

## 8. Run it

**Prerequisites:** Docker Desktop running, JDK 21, Maven.

```bash
# 1. Start Kafka + a web UI (KRaft mode — no ZooKeeper needed)
docker compose up -d

# 2. Run the Spring app (creates the 'orders' topic on startup)
./mvnw spring-boot:run          # Windows: mvnw.cmd spring-boot:run

# 3. Produce a message
curl -X POST localhost:8089/orders \
     -H "Content-Type: application/json" \
     -d '{"orderId":"A1","item":"Coffee","quantity":2}'
```

In the app logs you'll see the round trip:

```
SENT  OrderEvent[orderId=A1, item=Coffee, quantity=2] -> partition 1 offset 0
RECV  OrderEvent[orderId=A1, item=Coffee, quantity=2] (partition 1, offset 0)
```

**See it visually:** open the Kafka UI at **http://localhost:8080** → cluster `local` →
topic `orders` → Messages. Watch records land in partitions.

Send a few with the **same** `orderId` and some with different ones, and check which
partition each lands on — that's §5 in action.

```bash
docker compose down       # stop. add -v to also wipe stored messages
```

---

## 9. How the code maps to the concepts

| File | Concept it demonstrates |
|---|---|
| `config/KafkaTopicConfig.java` | Topic + partitions + replication factor (§4) |
| `model/OrderEvent.java` | The record value; JSON (de)serialization |
| `producer/OrderProducer.java` | Producing, keys, async send + ack callback (§5) |
| `consumer/OrderConsumer.java` | `@KafkaListener`, consumer group, offsets (§6, §7) |
| `controller/OrderController.java` | REST trigger to produce on demand |
| `application.yml` | bootstrap server, serializers, `acks`, `auto-offset-reset` |
| `docker-compose.yml` | A single-node KRaft broker + Kafka UI |

---

## 10. Things to try next (turn reading into understanding)

1. **Fan-out:** add a second `@KafkaListener` with a different `groupId` → every message logged twice (§6b).
2. **Scaling:** run two app instances (`--server.port=8090`) with the **same** group → partitions split between them (§6a).
3. **Ordering:** POST several events with the same `orderId`, then different ones; note the partition in the logs (§5).
4. **Replay:** `docker compose down` (keep volumes) → change the `groupId` to something new → restart → it re-reads from `earliest` (§7).
5. **Durability:** flip `acks` from `all` to `0` and read what you traded away (speed vs. safety).

---

## 11. Mental-model recap

- A topic is a **durable, replayable log**, not a delete-on-read queue.
- **Partitions** give parallelism; **keys** give per-key ordering; you only get order *within* a partition.
- **Same group splits work; different groups each get a full copy.**
- Offsets are **bookmarks**; default delivery is **at-least-once**, so be **idempotent**.
- Producers and consumers never know about each other — that decoupling is the whole point.
