# 1. Definition

# 2. Asynchronous messaging

# 3. Events

# 4. Broker


---

||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||

---


# 1. Definition

Kafka is an asynchronous, event-driven messaging platform.\
Producers don't expect consumers to process messages.\
They simply publish events on the broker and move on with their lives.

# 2. Asynchronous messaging

Producers send messages to the broker and continue processing them immediately, without waiting for confirmation of receipt or processing by the consumer.

# 3. Events

An **event** (also called a "message" or "record") is the basic unit of data in Kafka — it represents a fact that something happened.

## 3.1 Structure of an Event

Every event has a few key parts:

- **Key** — an optional identifier used for partitioning and ordering (e.g., a `user_id` or `order_id`)
- **Value** — the actual payload/data (e.g., `{"action": "purchase", "amount": 50}`)
- **Timestamp** — when the event was created or ingested
- **Headers** — optional metadata (key-value pairs) attached to the event
- **Offset** — a unique, sequential ID assigned to the event within its partition

## 3.2 Example

If a user adds an item to their cart, that could be an event:

```
Key: "user_123"
Value: {"action": "add_to_cart", "item": "sneakers", "price": 79.99}
Timestamp: 2026-08-19T10:15:30Z
```

## 3.3 Key Characteristics

1. **Immutable** — once written to Kafka, an event cannot be changed or deleted (only expired via retention policies)
2. **Ordered within a partition** — events with the same key go to the same partition and maintain their order
3. **Persisted** — events are stored on disk for a configurable retention period (not just passed through like a traditional message queue), so multiple consumers can read them independently, and even replay them later
4. **Published to a topic** — events live inside **topics**, which act like categories or logs (e.g., `orders`, `payments`, `user-clicks`)

## 3.4 How Events Flow

```
Producer → writes event → Topic (Partition) → Consumer(s) read event
```

- **Producers** publish events to topics
- **Kafka brokers** store these events durably, in order, within partitions
- **Consumers** subscribe to topics and read events, often tracking their own offset (position) so they know what they've already processed

## 3.5 Why This Matters

Kafka's event model enables **event-driven architecture**: instead of systems calling each other directly (like with REST APIs), they communicate by producing and consuming events asynchronously. This decouples services, allows replaying history, and supports real-time streaming analytics.

**Analogy**: Think of a Kafka topic like a bank's transaction ledger. Each deposit or withdrawal is an *event* — permanent, timestamped, and appended in order. Anyone with access to the ledger can review the full history or just watch for new entries, without altering past records.


# 4. Broker → Consumer

This is the step where a **consumer reads (pulls) events from a Kafka broker**.

## 4.1 The Core Model: Pull, Not Push

Unlike many messaging systems where the broker *pushes* messages to subscribers, Kafka consumers **pull** data from brokers. The consumer decides when and how much to read, based on its own pace.

```
Consumer → sends fetch request → Broker
Broker → returns batch of events → Consumer
```

## 4.2 How It Works Step by Step

1. **Consumer connects to a broker** and subscribes to one or more topics (e.g., `orders`)
2. **Consumer sends a "fetch" request**, saying: "give me events starting at offset X in partition Y"
3. **Broker reads from disk** (the partition's log file) and returns a batch of events starting from that offset
4. **Consumer processes the events** (e.g., saves to a database, triggers a notification)
5. **Consumer commits the offset** — marking "I've successfully processed up to here" — so if it restarts, it knows where to resume

## 4.3 Key Concepts

**Offset tracking**
- Each consumer (or consumer group) tracks its own offset per partition
- This is stored in a special internal Kafka topic called `__consumer_offsets`
- This means multiple consumers can read the *same* topic independently, each at their own position — nothing is "consumed" and removed like in a traditional queue

**Consumer Groups**
- Consumers are usually organized into **consumer groups**
- Kafka automatically splits partitions across the consumers in a group, so each partition is read by only *one* consumer in that group at a time (this is how Kafka parallelizes processing)
- If you have 4 partitions and 2 consumers in a group, each consumer reads ~2 partitions

```
Topic "orders" (4 partitions)
        │
        ├── Partition 0 ─┐
        ├── Partition 1 ─┼─→ Consumer A (group: "order-service")
        ├── Partition 2 ─┐
        └── Partition 3 ─┼─→ Consumer B (group: "order-service")
```

**Replaying data**
- Because Kafka doesn't delete events on read, a consumer can "rewind" its offset and re-read old events — useful for reprocessing after a bug fix or backfilling a new system

## 4.4 Analogy

Think of a broker like a library shelf holding an ordered set of books (events). A consumer is a reader who walks up and says "give me the next book after page 42." The reader controls their own reading speed — the librarian (broker) doesn't chase them down to hand them the next one.





