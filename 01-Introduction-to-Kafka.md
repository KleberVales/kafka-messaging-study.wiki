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

Want me to go deeper into any part — like partitioning, consumer groups, or the difference between Kafka events and traditional message queue messages?

# 4. Broker → Consumer



