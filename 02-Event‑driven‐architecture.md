# 1. topics


## 1.1 Basic Idea
## 1.2 Topics Are Split into Partitions
## 1.3 How Events Land in a Partition
## 1.4 Key Properties of Topics
## 1.5 Visualizing It Together
## 1.6 Analogy

# 2. Partitions in Kafka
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

