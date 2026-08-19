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
# 4. Consumers in Kafka
# 5. Basic Event‑Stream Design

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



