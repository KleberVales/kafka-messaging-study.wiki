# 1. topics


## 1.1 Basic Idea
## 1.2 Topics Are Split into Partitions
## 1.3 How Events Land in a Partition
## 1.4 Key Properties of Topics
## 1.5 Visualizing It Together
## 1.6 Analogy

# 2. Partitions in Kafka

## 2.1 Why Partitions Exist
## 2.2 Offsets — Position Within a Partition
## 2.3 Ordering Guarantee
## 2.4 Partitions Enable Parallelism
## 2.5 Replication for Fault Tolerance
## 2.6 Choosing the Number of Partitions

# 3. Producers in Kafka

## 3.1 What a Producer Does
## 3.2 Choosing a Partition
## 3.3 Serialization
## 3.4 Acknowledgment (`acks`) — Durability vs Speed
## 3.5 Batching and Throughput
## 3.6 Idempotence and Exactly-Once Semantics
## 3.7 Producer Workflow Summary

# 4. Consumers in Kafka

## 4.1 Pull Model
## 4.2 Consumer Groups
## 4.3 Offsets and Tracking Progress
## 4.4 Rebalancing
## 4.5 Delivery Semantics
## 4.6 Replaying Data

# 5. Basic Event‑Stream Design

## 5.1 Identify Your Events
## 5.2 Decide Topic Granularity
## 5.3 Design the Event Schema
## 5.4 Choose the Partition Key
## 5.5 Design Consumers Around Bounded Responsibility
## 5.6 Think About Idempotency Early
## 5.7 Plan Retention and Compaction
## 5.8 Putting It Together — A Simple Example Flow
## 5.9 Common Pitfalls to Avoid

---

||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||

---

# 1. Topics in Kafka

A **topic** is the category or feed name to which events are published. It's the fundamental organizational unit in Kafka — similar to a table in a database or a folder in a filesystem, but built for continuous streams of data instead of static records.

## 1.1 Basic Idea

```
Producers → write events → Topic → Consumers read events
```

Producers don't send events to specific consumers — they just publish to a **topic**. Any number of consumers can then subscribe to that topic and read the events independently.

**Examples of topics:**
- `orders` — every order placed on an e-commerce site
- `user-clicks` — every click event from a website
- `payment-transactions` — every payment processed

## 1.2 Topics Are Split into Partitions

A topic isn't one single log — it's divided into **partitions**, which are the actual units of storage and parallelism.

```
Topic: "orders"
├── Partition 0: [event0, event1, event2, event3, ...]
├── Partition 1: [event0, event1, event2, ...]
└── Partition 2: [event0, event1, event2, event3, event4, ...]
```

- Each partition is an **ordered, immutable, append-only log**
- Events are only guaranteed to be ordered **within a partition**, not across the whole topic
- More partitions = more parallelism (more consumers can read simultaneously)

## 1.3 How Events Land in a Partition

- If an event has a **key** (e.g., `user_id`), Kafka hashes the key to consistently route it to the same partition — this keeps all events for that key in order
- If an event has **no key**, Kafka distributes events across partitions in a round-robin fashion for load balancing

## 1.4 Key Properties of Topics

| Property | Description |
|---|---|
| **Multi-producer / multi-consumer** | Many producers can write to a topic, many consumer groups can read from it independently |
| **Retention** | Events are kept for a configured time (e.g., 7 days) or size limit, regardless of whether they've been read |
| **Replication** | Each partition is replicated across multiple brokers for fault tolerance (e.g., replication factor 3) |
| **Immutable log** | You can't edit or delete individual events — only whole segments expire based on retention |

## 1.5 Visualizing It Together

```
                 Topic: "orders"
        ┌─────────────────────────────┐
        │  Partition 0 (Broker 1)     │
        │  Partition 1 (Broker 2)     │
        │  Partition 2 (Broker 3)     │
        └─────────────────────────────┘
              ▲                  │
   Producers ─┘                  └─→ Consumers (in consumer groups)
```

## 1.6 Analogy

Think of a topic like a **YouTube channel**. The channel is the topic. Videos are events, uploaded (produced) over time. Many people (consumers) can subscribe and watch at their own pace, and old videos stay available unless the channel owner deletes them.


# 2. Partitions in Kafka

A **partition** is the actual unit of storage, ordering, and parallelism in Kafka. A topic is a logical name — the partitions are where the real data lives, split into multiple ordered logs.

## 2.1 Why Partitions Exist

A single log file has a hard limit: only one process can efficiently write to and read from it at high throughput. Partitions solve this by splitting a topic into multiple independent logs, which can be:

- **Spread across different brokers** (servers) — for scalability
- **Read in parallel** by multiple consumers — for speed

```
Topic: "orders" (3 partitions)

Partition 0: [e0][e1][e2][e3][e4]...
Partition 1: [e0][e1][e2]...
Partition 2: [e0][e1][e2][e3]...
```

Each partition is an **append-only, ordered log**. New events are always added to the end.

## 2.2 Offsets — Position Within a Partition

Every event in a partition gets a sequential ID called an **offset**, starting at 0.

```
Partition 0:
Offset:  0     1     2     3     4
Event:  [A]   [B]   [C]   [D]   [E]
```

- Offsets are **only unique within a partition** (Partition 0's offset 3 is unrelated to Partition 1's offset 3)
- Consumers track "how far they've read" using these offsets

## 2.3 Ordering Guarantee

Kafka guarantees order **only within a single partition** — not across an entire topic.

- If order matters for a group of events (e.g., all events for `user_123`), they need to land in the same partition
- This is done by using the same **key** for those events — Kafka hashes the key to deterministically pick a partition

```
producer.send("orders", key="user_123", value=event)
                          │
                          └─→ hash("user_123") % num_partitions → always Partition 1
```

If you don't provide a key, Kafka spreads events round-robin (or via a sticky partitioner) across partitions for even load — but then you lose cross-event ordering guarantees.

## 2.4 Partitions Enable Parallelism

Partitions are the reason Kafka can scale horizontally. Within a **consumer group**, each partition is assigned to exactly one consumer at a time.

```
Topic "orders" — 3 partitions, Consumer Group "billing"

Partition 0 ──→ Consumer A
Partition 1 ──→ Consumer B
Partition 2 ──→ Consumer C
```

- More partitions = more consumers can work in parallel = higher throughput
- But: **you can't have more active consumers (in one group) than partitions** — extra consumers just sit idle

```
4 partitions, 6 consumers in the group:
Partition 0 → Consumer A
Partition 1 → Consumer B
Partition 2 → Consumer C
Partition 3 → Consumer D
Consumer E → idle (no partition to read)
Consumer F → idle (no partition to read)
```

## 2.5 Replication for Fault Tolerance

Each partition can be **replicated** across multiple brokers. One replica is the **leader** (handles all reads/writes), and the others are **followers** (passively copy data).

```
Partition 0:
  Broker 1: [Leader]    ← producers/consumers talk to this
  Broker 2: [Follower]  ← copies data from leader
  Broker 3: [Follower]  ← copies data from leader
```

If the broker hosting the leader fails, one of the followers is automatically promoted to leader — no data loss (as long as replicas were in sync).


## 2.6 Choosing the Number of Partitions

Trade-offs to consider:

| More partitions | Fewer partitions |
|---|---|
| Higher parallelism / throughput | Simpler to manage |
| More open file handles per broker | Less overhead |
| Slower leader elections/rebalances | Less parallel throughput ceiling |
| Better load distribution | Risk of "hot" partitions if keys are uneven |

A common rule of thumb: start with a number based on expected throughput and consumer parallelism needs (e.g., partitions ≥ max number of consumers you'll ever run in one group), then adjust based on monitoring. Note that **partitions can be added later, but never removed** from a topic, and adding partitions can disrupt key-to-partition mapping for existing keyed data.

## 2.7 Analogy

Think of a topic like a highway, and partitions like individual lanes. Cars (events) enter a lane and always travel in order within that lane (no order guarantee *across* lanes). More lanes = more cars can move at once = higher throughput. But you need enough drivers (consumers) to use all the lanes, or some just sit empty.

# 3. Producers in Kafka

A **producer** is any client application that publishes (writes) events to Kafka topics. It's the "source" side of the pipeline — producers don't know or care who's consuming the data; they just send events to a topic and Kafka handles the rest.

```
Producer → writes event → Topic (Partition) → Consumer(s) read later
```

## 3.1 What a Producer Does

1. Takes a piece of data (the event)
2. Optionally attaches a **key**
3. Serializes the key/value into bytes
4. Decides which **partition** to send it to
5. Sends it to the partition's **leader broker**
6. Waits for an acknowledgment (based on config)

## 3.2 Choosing a Partition

This is one of the most important jobs of a producer.

**With a key:**
```
producer.send("orders", key="user_123", value=event)
                          │
                          └─→ hash("user_123") % num_partitions → Partition 1 (always)
```
All events with the same key always land in the same partition — preserving order for that key.

**Without a key:**
Kafka uses a partitioner (round-robin or the modern "sticky partitioner") to spread events evenly across partitions, but you lose ordering guarantees across the whole topic.

**Custom partitioner:**
You can also write your own logic (e.g., route VIP customers' events to a dedicated partition).


## 3.3 Serialization

Producers must convert objects into bytes before sending. Common serializers:

- `StringSerializer`
- `JSONSerializer`
- `AvroSerializer` / `ProtobufSerializer` (common in production, often paired with a **Schema Registry** to enforce consistent event structure over time)

```
Event object → Serializer → bytes → sent to broker
```

## 3.4 Acknowledgment (`acks`) — Durability vs Speed

This setting controls how "sure" the producer wants to be that data was safely written before considering the send successful.

| `acks` value | Behavior | Trade-off |
|---|---|---|
| `acks=0` | Fire and forget — don't wait for any response | Fastest, but risk of data loss |
| `acks=1` | Wait for the partition **leader** to acknowledge | Balanced — leader loss before replication = possible loss |
| `acks=all` (or `-1`) | Wait for **all in-sync replicas** to acknowledge | Safest, slightly slower |


## 3.5 Batching and Throughput

Producers don't send one event at a time by default — they **batch** events together for efficiency:

- `batch.size` — max bytes to accumulate before sending a batch
- `linger.ms` — how long to wait before sending, even if the batch isn't full (small delay traded for higher throughput)
- `compression.type` — e.g., `gzip`, `snappy`, `lz4` — compress batches to reduce network/disk usage

```
Events trickling in → buffered in memory → sent as one batch when full OR linger.ms expires
```

## 3.6 Idempotence and Exactly-Once Semantics

By default, network retries could cause **duplicate events** (e.g., broker got the write but the ack was lost, so the producer retries).

- `enable.idempotence=true` — Kafka assigns each producer a unique ID and sequence number per partition, so brokers can detect and drop duplicates
- Combined with transactions, this enables **exactly-once processing** across producer → topic → consumer pipelines

## 3.1 What a Producer Does
## 3.2 Choosing a Partition
## 3.3 Serialization
## 3.4 Acknowledgment (`acks`) — Durability vs Speed
## 3.5 Batching and Throughput
## 3.6 Idempotence and Exactly-Once Semantics
## 3.7 Producer Workflow Summary

```
1. App creates event
2. Producer serializes it
3. Producer picks a partition (via key or partitioner)
4. Event added to an internal batch/buffer
5. Batch sent to the partition's leader broker
6. Broker replicates to followers (based on acks setting)
7. Producer receives acknowledgment (or retries on failure)
```

## 3.8 Analogy

A producer is like someone mailing letters (events) into a specific mailbox (partition) at a post office (broker). If they write the same recipient's name (key) every time, all their letters get sorted into the same mailbox slot, in order. They can choose to mail things one-by-one (fast but riskier) or bundle several letters into one trip (batching) and even request a delivery receipt (`acks`) to be sure the post office actually received them.

# 4. Consumers in Kafka

A **consumer** is a client application that subscribes to topics and reads (pulls) events from Kafka. It's the "sink" side of the pipeline — consumers process events at their own pace, independently of producers and other consumers.

```
Broker (Topic/Partitions) → Consumer pulls events → processes them
```

## 4.1 Pull Model

Kafka consumers **pull** data rather than have it pushed to them. The consumer sends a fetch request specifying an offset, and the broker returns a batch of events starting from there.

```
Consumer → "give me events from Partition 0, offset 42 onward" → Broker
Broker → returns batch of events → Consumer
```

This gives consumers full control over their pace — they can slow down, speed up, pause, or replay without the broker needing to manage delivery state per consumer.

## 4.2 Consumer Groups

Consumers are typically organized into **consumer groups** — a named set of consumers that cooperate to read a topic.

- Kafka assigns each partition to exactly **one consumer** within a group at a time
- This is how Kafka achieves parallel processing: more partitions + more consumers in a group = more parallel throughput
- Different consumer groups are fully independent — each group tracks its own offsets and reads the topic at its own pace

```
Topic "orders" (4 partitions)

Consumer Group "billing":
  Partition 0 → Consumer A
  Partition 1 → Consumer B
  Partition 2 → Consumer C
  Partition 3 → Consumer C  (fewer consumers than partitions = one handles two)

Consumer Group "analytics":
  Partition 0 → Consumer X
  Partition 1 → Consumer X
  Partition 2 → Consumer Y
  Partition 3 → Consumer Y
```

Both groups read the *same* events from the *same* topic, completely independently — this is how Kafka supports multiple downstream systems consuming the same data stream.

## 4.3 Offsets and Tracking Progress

- Each consumer tracks its position (offset) per partition
- Offsets are committed (saved) to a special internal Kafka topic: `__consumer_offsets`
- Committing can be:
  - **Automatic** (`enable.auto.commit=true`) — committed periodically in the background
  - **Manual** — the app explicitly commits after successfully processing (safer, avoids losing/duplicating work on crash)

```
Read event → process event → commit offset → read next event
```

If a consumer crashes before committing, it will re-read from the last committed offset on restart — meaning **at-least-once** processing is the default behavior (you might reprocess a few events, but you won't skip any).

## 4.4 Rebalancing

When a consumer joins or leaves a group (e.g., crashes, scales up, deploys), Kafka triggers a **rebalance** — partitions are reassigned among the remaining/new consumers in the group.

```
Before: Consumer A has Partitions 0,1 | Consumer B has Partitions 2,3
Consumer B crashes
After rebalance: Consumer A has Partitions 0,1,2,3
```

- During a rebalance, consumption pauses briefly while partitions are reassigned
- Newer Kafka versions support **incremental/cooperative rebalancing** to minimize this disruption (instead of stopping all consumers, only the affected partitions pause)

## 4.5 Delivery Semantics

| Semantic | How it works | Trade-off |
|---|---|---|
| **At-most-once** | Commit offset before processing | Risk of losing events if crash happens after commit but before processing |
| **At-least-once** | Commit offset after processing (default/common) | Risk of reprocessing duplicates if crash happens after processing but before commit |
| **Exactly-once** | Use transactions (producer + consumer coordinated) | Most complex, but no loss or duplication |

## 4.6 Replaying Data

Because Kafka retains events (doesn't delete them on read), a consumer can:
- Reset its offset backward to reprocess old events (e.g., after fixing a bug)
- Start from `earliest` (beginning of retained log) or `latest` (only new events) when first joining a group

```
consumer.seek(partition, offset=0)  // rewind and replay everything
```

## 4.7 Analogy

A consumer group is like a team of warehouse workers unloading a shipping container (the topic) that has multiple loading docks (partitions). Each dock is worked by only one person at a time. If a worker leaves, the others redistribute the remaining docks (rebalancing). Each worker keeps a personal checklist (offset) of what they've unloaded, so if they step away and come back, they know exactly where to resume — and since nothing is actually removed from the container until it expires, other teams (consumer groups) can come unload the exact same shipment independently, on their own schedule.

# 5. Basic Event-Stream Design in Kafka

This is about how to actually **design** a system using Kafka — deciding what topics to create, how to structure events, and how data should flow from producers to consumers. Think of it as moving from "what are the Kafka building blocks" to "how do I put them together."

## 5.1 Identify Your Events

Start by asking: **what happened** in your system that other parts of the system (or other teams) care about?

Examples for an e-commerce platform:
- `OrderPlaced`
- `PaymentProcessed`
- `InventoryUpdated`
- `UserSignedUp`
- `ShipmentDelivered`

Each of these becomes a candidate **topic** — or a group of related event types living in one topic.

## 5.2 Decide Topic Granularity

Two common approaches:

**One topic per event type** (fine-grained)
```
orders.placed
orders.cancelled
payments.processed
payments.failed
```
- Pro: consumers can subscribe to exactly what they need
- Con: many topics to manage; harder to see "everything about an order" in one place

**One topic per entity/domain, with event type inside the payload** (coarse-grained)
```
Topic: "orders"
{ "eventType": "OrderPlaced", "orderId": "123", ... }
{ "eventType": "OrderCancelled", "orderId": "123", ... }
```
- Pro: all events for an entity stay ordered together (same key → same partition)
- Con: consumers must filter for the event types they care about

Most real systems lean toward the second pattern for anything where **order across event types matters** (e.g., you don't want `OrderCancelled` processed before `OrderPlaced`).

## 5.3 Design the Event Schema

Every event should be **self-describing** and stable over time. A typical structure:

```json
{
  "eventId": "uuid",
  "eventType": "OrderPlaced",
  "eventTime": "2026-08-19T10:15:30Z",
  "version": "1.0",
  "key": "order_123",
  "payload": {
    "orderId": "123",
    "customerId": "user_456",
    "amount": 79.99,
    "items": [...]
  }
}
```

Key fields to always include:
- **`eventId`** — unique ID (helps consumers dedupe)
- **`eventType`** — what kind of event this is
- **`eventTime`** — when it actually happened (vs. Kafka's own ingestion timestamp)
- **`version`** — schema version, so consumers can handle change gracefully

In production, this is usually enforced with **Avro/Protobuf + Schema Registry**, so producers can't publish malformed events and consumers get compatibility guarantees.

## 5.4 Choose the Partition Key

The key decision: **what needs to stay in order?**

| Use case | Good key |
|---|---|
| All events for one order must be processed in order | `orderId` |
| All events for one user must be processed in order | `userId` |
| No ordering requirement, just need even load | No key (round-robin) |

```
producer.send("orders", key=orderId, value=event)
```

Picking the wrong key is one of the most common design mistakes — e.g., keying by `customerId` when a heavy customer generates way more events than others creates a "hot partition."

## 5.5 Design Consumers Around Bounded Responsibility

Each consumer group should represent **one independent concern**:

```
Topic: "orders"
        │
        ├── Consumer Group "billing-service"     → charges the customer
        ├── Consumer Group "inventory-service"    → decrements stock
        ├── Consumer Group "notification-service" → sends confirmation email
        └── Consumer Group "analytics-pipeline"   → loads into data warehouse
```

Each group reads the *same* stream independently, at its own pace, with its own failure handling. This decoupling is the core benefit of event-driven design — `orders` doesn't need to know these consumers exist.

## 5.6 Think About Idempotency Early

Since Kafka guarantees **at-least-once** delivery by default, consumers *will* occasionally see the same event twice (after a crash/restart). Design consumers to be **idempotent** — processing the same event twice produces the same result as processing it once.

```
// Bad: not idempotent
balance += event.amount

// Good: idempotent
if not already_processed(event.eventId):
    balance += event.amount
    mark_processed(event.eventId)
```

## 5.7 Plan Retention and Compaction

- **Time/size-based retention** (`retention.ms`, `retention.bytes`) — good for event logs (e.g., clickstream) where old data naturally expires
- **Log compaction** (`cleanup.policy=compact`) — Kafka keeps only the *latest* value per key, useful for representing current state (e.g., a `user-profile` topic where you only care about the latest version of each user)

```
Compacted topic "user-profiles":
Before: [user1:v1] [user2:v1] [user1:v2] [user1:v3]
After compaction: [user2:v1] [user1:v3]   ← only latest per key kept
```

## 5.8 Putting It Together — A Simple Example Flow

```
[Order Service] 
     │ produces OrderPlaced (key=orderId)
     ▼
Topic: "orders" (6 partitions, retention=7 days)
     │
     ├──→ [Billing Consumer Group]     → charges card
     ├──→ [Inventory Consumer Group]   → reserves stock
     └──→ [Email Consumer Group]       → sends confirmation
```

Each service is independently deployable, independently scalable (by adjusting consumers per group), and if one goes down, it just resumes from its last committed offset — no events are lost.

## 5.9 Common Pitfalls to Avoid

| Pitfall | Why it hurts |
|---|---|
| Too few partitions | Caps future parallelism; hard to increase without breaking key ordering |
| No schema versioning | Breaking changes crash downstream consumers |
| Keying by something skewed (e.g., "region" with 90% traffic in one region) | Creates hot partitions |
| Assuming exactly-once by default | Leads to double-processing bugs (e.g., double-charging) |
| One giant topic for unrelated events | Forces every consumer to filter out noise |









