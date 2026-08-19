# 1. building robust clients

## 1.1 Robust Producers
## 1.2 Robust Consumers
## 1.3 Cross-Cutting Concerns for Both

# 2. Handling Serialization

## 2.1 Built-in Serializers/Deserializers
## 2.2 JSON Serialization
## 2.3 Avro (with Schema Registry) — The Common Production Choice
## 2.4 Protobuf — Alternative to Avro
## 2.5 Handling Deserialization Errors
## 2.6 Choosing a Format
## 2.7 Common Pitfalls

# 3. Delivery Guarantees

## 3.1 The Three Semantics
## 3.2 Producer-Side: Delivery to the Broker
## 3.3 Consumer-Side: Processing and Committing
## 3.4 Exactly-Once Semantics (EOS) — Transactions
## 3.5 Putting It Together — Common Configurations
## 3.6 Common Pitfalls

# 4. Fine Tuning Latency/Throughput

## 4.1 Producer-Side Tuning
## 4.2 Consumer-Side Tuning
## 4.3 Broker-Side Tuning
## 4.4 Network and Batch Size at the OS Level
## 4.5 Common Tuning Profiles
## 4.6 Measuring Before Tuning

---

||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||

---

# 1. Building Robust Clients in Kafka

"Robust" here means your producer and consumer survive real-world failure conditions — broker restarts, network blips, rebalances, slow consumers, poison messages — without losing data, crashing silently, or getting stuck. This is less about the happy path and more about defensive engineering.

---

## 1.1 Robust Producers

### Handle Errors on Every Send

The biggest mistake in producer code is "fire and forget" without checking the result. Kafka's `send()` is asynchronous — you must attach a callback (or check the future) to know if it actually succeeded.

```java
producer.send(new ProducerRecord<>("orders", key, value), (metadata, exception) -> {
    if (exception != null) {
        // This is where real handling belongs — not just a log line
        log.error("Failed to send record", exception);
        handleFailure(key, value, exception);
    } else {
        log.debug("Sent to partition {} offset {}", metadata.partition(), metadata.offset());
    }
});
```

```python
def on_error(exc):
    logger.error(f"Failed to deliver message: {exc}")
    handle_failure(exc)

producer.send('orders', key=key, value=value).add_errback(on_error)
```

Never assume a `send()` call succeeded just because it didn't throw immediately — with async clients, the real failure often shows up in the callback, well after the call returns.

### Retry Configuration — Let the Client Do the Work

Kafka producers have built-in retry logic. Don't roll your own retry loop on top unless you have a specific reason — it's easy to create duplicate sends by accident.

```properties
retries=2147483647          # effectively "retry until delivery.timeout.ms expires"
delivery.timeout.ms=120000  # total time allowed for a record to be acknowledged
retry.backoff.ms=100        # wait between retries
```

`delivery.timeout.ms` is the real safety net — it bounds how long the client will keep retrying before giving up and calling your error callback.

### Idempotent Producer — Avoid Duplicate Writes on Retry

Without idempotence, a retry after a lost acknowledgment can write the same event twice.

```properties
enable.idempotence=true
```

This makes the producer attach a sequence number per partition, so the broker can silently drop duplicates caused by retries. As of recent Kafka versions, this is **on by default** when you don't explicitly disable it — but it's worth setting explicitly so it's clear in your config.

### Handle Non-Retryable Errors Explicitly

Some errors will never succeed no matter how many times you retry — these need different handling than a network blip:

| Error type | Example | What to do |
|---|---|---|
| Retryable | `NotLeaderForPartitionException`, timeout | Let the client retry automatically |
| Non-retryable | `RecordTooLargeException`, `SerializationException` | Log, alert, route to dead-letter, don't retry |
| Authorization | `TopicAuthorizationException` | Fail fast, alert — this is a config/permissions problem |

```java
if (exception instanceof RetriableException) {
    // client already retried internally — this means retries exhausted
    sendToDeadLetterQueue(key, value, exception);
} else {
    // non-retryable — retrying won't help
    alertOnCriticalFailure(key, value, exception);
}
```

### Graceful Shutdown — Don't Lose In-Flight Messages

If your app exits while messages are still buffered, you lose them. Always flush before closing.

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    producer.flush();   // block until all buffered records are sent
    producer.close(Duration.ofSeconds(30));
}));
```

```python
try:
    # app logic
    pass
finally:
    producer.flush(timeout=30)
    producer.close()
```

### Backpressure — Don't Let the Buffer Fill Silently

If the broker is slow and you keep calling `send()`, the producer's internal buffer (`buffer.memory`) can fill up, causing `send()` to block or throw `BufferExhaustedException`. Monitor this rather than being surprised by it:

```properties
buffer.memory=33554432     # total memory for unsent records
max.block.ms=60000         # how long send() blocks before throwing, once buffer is full
```

## 1.2 Robust Consumers

### Never Let an Exception Kill the Poll Loop Silently

An uncaught exception inside message processing shouldn't take down the whole consumer without a plan.

```java
while (running) {
    try {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord<String, String> record : records) {
            try {
                process(record);
            } catch (Exception e) {
                // one bad message shouldn't stop the whole batch
                handleProcessingFailure(record, e);
            }
        }
        consumer.commitSync();
    } catch (WakeupException e) {
        // expected during shutdown — not a real error
        if (!running) break;
    } catch (Exception e) {
        log.error("Unexpected error in poll loop", e);
        // decide: retry, backoff, or exit depending on severity
    }
}
```

### Handle "Poison Messages"

A poison message is one that fails processing every time (e.g., malformed JSON). Without a strategy, your consumer can get stuck retrying the same offset forever.

```java
int retryCount = getRetryCount(record);
if (retryCount > MAX_RETRIES) {
    sendToDeadLetterTopic(record);   // don't block the partition forever
    commitOffset(record);            // move past it
} else {
    incrementRetryCount(record);
    throw new RetriableProcessingException();
}
```

A **dead-letter topic** (e.g., `orders.dlq`) is the standard pattern — route unprocessable messages there for manual inspection instead of blocking the partition.

### Manual Offset Commits for Safety

Auto-commit (`enable.auto.commit=true`) commits on a timer, regardless of whether you actually finished processing. That can silently lose messages if a crash happens between the commit and the processing finishing.

```properties
enable.auto.commit=false
```

```java
while (running) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }
    consumer.commitSync();  // only commit after successful processing
}
```

For higher throughput, use `commitAsync()` with a callback for logging, but do a final `commitSync()` on shutdown to guarantee the last commit lands:

```java
try {
    while (running) {
        var records = consumer.poll(Duration.ofMillis(500));
        process(records);
        consumer.commitAsync((offsets, exception) -> {
            if (exception != null) log.warn("Async commit failed", exception);
        });
    }
} finally {
    try {
        consumer.commitSync();  // final, blocking commit before shutdown
    } finally {
        consumer.close();
    }
}
```

### Handle Rebalances Gracefully

When a rebalance happens, partitions get reassigned. If you're holding uncommitted state in memory tied to a partition, you need to clean it up.

```java
consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        // commit any in-progress work before losing these partitions
        consumer.commitSync(currentOffsets);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // e.g., reload local state/cache for newly assigned partitions
        loadStateForPartitions(partitions);
    }
});
```

### Avoid Long Processing Times Inside `poll()`

If processing a batch takes longer than `max.poll.interval.ms`, Kafka assumes the consumer is dead and triggers a rebalance — even though it's just slow.

```properties
max.poll.interval.ms=300000   # increase if processing is inherently slow
max.poll.records=100          # or reduce batch size instead
```

For genuinely slow processing (e.g., calling a slow external API per message), consider offloading work to a thread pool rather than doing it inline in the poll loop — but be careful to commit offsets only after that async work actually completes.

### Graceful Shutdown

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    running = false;
    consumer.wakeup();   // interrupts a blocked poll() call safely
}));
```

`wakeup()` is the correct way to break a consumer out of `poll()` — it throws a `WakeupException` that you catch and treat as a clean shutdown signal (see the poll loop example above).

---

## 1.3 Cross-Cutting Concerns for Both

### Health Checks and Monitoring

Track metrics that reveal problems before they become outages:

| Metric | Warns you about |
|---|---|
| `records-lag-max` (consumer) | Consumer falling behind — approaching data loss on retention expiry |
| `request-latency-avg` (producer) | Broker or network slowness |
| Error/retry rate | Systemic issues vs. one-off blips |
| `consumer group rebalance rate` | Unstable consumers (crashing/restarting frequently) |

### Connection and Timeout Configuration

```properties
request.timeout.ms=30000
session.timeout.ms=10000       # consumer: how long before broker considers it dead
heartbeat.interval.ms=3000     # consumer: should be ~1/3 of session.timeout.ms
reconnect.backoff.ms=50
reconnect.backoff.max.ms=1000
```

Setting `session.timeout.ms` too low causes unnecessary rebalances under minor load spikes; too high delays detecting a genuinely dead consumer.

### Testing for Robustness

A client isn't "robust" until it's been tested against failure, not just the happy path:

- Kill a broker mid-send — does the producer retry and recover, or hang?
- Kill a consumer mid-batch — does reprocessing on restart stay idempotent?
- Feed a malformed message — does it go to the DLQ, or does it wedge the consumer?
- Simulate slow consumer processing — does it trigger unwanted rebalances?

# 2. Handling Serialization in Kafka

Kafka itself only deals in **bytes** — it has no idea what a "string," "integer," or "JSON object" is. Serialization is the process of converting your application's objects into bytes before sending (producer side), and deserialization converts bytes back into objects (consumer side). Getting this wrong is one of the most common sources of production incidents — a bad serializer/deserializer mismatch can crash consumers or silently corrupt data.

```
Producer: Object → Serializer → bytes → Kafka
Consumer: bytes → Kafka → Deserializer → Object
```

---

## 2.1 Built-in Serializers/Deserializers

Kafka ships with basic (de)serializers for simple types:

```properties
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=org.apache.kafka.common.serialization.StringSerializer
```

Common ones: `StringSerializer`, `IntegerSerializer`, `LongSerializer`, `ByteArraySerializer`.

**The producer and consumer must agree on the format.** If a producer serializes with `StringSerializer` and a consumer tries `IntegerDeserializer`, you'll get deserialization exceptions or garbage data — Kafka does not enforce this match for you.

```java
// Producer
props.put("key.serializer", StringSerializer.class.getName());
props.put("value.serializer", StringSerializer.class.getName());

// Consumer — must match!
props.put("key.deserializer", StringDeserializer.class.getName());
props.put("value.deserializer", StringDeserializer.class.getName());
```

Raw strings/JSON are fine for prototyping, but they have real downsides in production: no schema enforcement, no compact binary encoding, and no built-in compatibility checking when fields change.

---

## 2.2 JSON Serialization

A common step up from raw strings — human-readable, widely supported, but not compact and has no built-in schema enforcement.

```java
public class JsonSerializer<T> implements Serializer<T> {
    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, T data) {
        try {
            return mapper.writeValueAsBytes(data);
        } catch (Exception e) {
            throw new SerializationException("Error serializing JSON", e);
        }
    }
}
```

```python
import json

def json_serializer(obj):
    return json.dumps(obj).encode('utf-8')

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=json_serializer
)
```

**Downsides in production:**
- No schema validation — a producer can send malformed or incompatible JSON and nothing stops it until a consumer breaks
- Larger payload size vs. binary formats (impacts network/storage cost at scale)
- Field renames/type changes silently break consumers with no compile-time or registry-level warning

---

## 2.3 Avro (with Schema Registry) — The Common Production Choice

Avro is a compact binary format with a formal schema. Combined with **Confluent Schema Registry** (or equivalents), producers and consumers validate against a shared, versioned schema — catching incompatible changes before they hit production.

### Define a Schema

```json
{
  "type": "record",
  "name": "OrderPlaced",
  "namespace": "com.example.orders",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "customerId", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "eventTime", "type": "long"}
  ]
}
```

### Producer Config

```properties
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
schema.registry.url=http://localhost:8081
```

```java
Producer<String, OrderPlaced> producer = new KafkaProducer<>(props);
OrderPlaced event = OrderPlaced.newBuilder()
    .setOrderId("123")
    .setCustomerId("user_456")
    .setAmount(79.99)
    .setEventTime(System.currentTimeMillis())
    .build();

producer.send(new ProducerRecord<>("orders", event.getOrderId(), event));
```

### What Happens Under the Hood

1. Producer serializes the object using the Avro schema
2. Before sending, it checks the **Schema Registry** — if the schema is new, it registers it; if it already exists, it just gets the schema ID
3. Kafka message payload = `[magic byte][schema ID][Avro binary data]` — not the full schema, just a 4-byte ID reference
4. Consumer reads the schema ID from the payload, fetches the actual schema from the registry (cached after first fetch), and deserializes accordingly

```
Message bytes: [0x00][schema_id: 4 bytes][avro binary payload]
```

This is why Avro payloads are so compact — the schema itself isn't repeated in every message, just a small ID.

### Schema Evolution and Compatibility

The Schema Registry enforces a compatibility mode so producers can't publish breaking changes without a deliberate override:

| Compatibility mode | Rule | Use case |
|---|---|---|
| `BACKWARD` | New schema can read old data | Consumers upgrade first |
| `FORWARD` | Old schema can read new data | Producers upgrade first |
| `FULL` | Both directions work | Safest, most restrictive |
| `NONE` | No checks | Dangerous — avoid in production |

Safe evolution practices:
- **Adding a field** → give it a default value, so old consumers reading new data (or vice versa) don't break
- **Removing a field** → only safe if it already had a default
- **Renaming a field** → not safe by default; treat as remove + add, or use Avro aliases

```json
// Safe addition — has a default
{"name": "discountCode", "type": ["null", "string"], "default": null}
```

---

## 2.4 Protobuf — Alternative to Avro

Similar goals to Avro (compact binary, schema-driven, Schema Registry support) but schema-first with `.proto` files and strongly typed generated classes — popular when you're already using Protobuf/gRPC elsewhere in your stack.

```protobuf
syntax = "proto3";

message OrderPlaced {
  string order_id = 1;
  string customer_id = 2;
  double amount = 3;
  int64 event_time = 4;
}
```

```properties
value.serializer=io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer
```

Key difference from Avro: Protobuf field compatibility is based on **field numbers**, not field names — as long as you don't reuse a field number for something else, adding/removing fields is generally safe.

---

## 2.5 Handling Deserialization Errors

Bad or unexpected bytes on a topic (e.g., a rogue producer, a schema mismatch, a corrupted message) will throw a `SerializationException` on `poll()` — and by default this can crash your consumer loop entirely if uncaught.

### Wrap the Poll Loop

```java
try {
    ConsumerRecords<String, OrderPlaced> records = consumer.poll(Duration.ofMillis(500));
} catch (SerializationException e) {
    // the record that broke isn't even available here in older clients —
    // this is why the deserializer-level handler below is often better
    log.error("Deserialization failed", e);
}
```

### Better: Use an `ErrorHandlingDeserializer`

Kafka's `ErrorHandlingDeserializer` wraps your real deserializer and routes failures to a callback instead of crashing the poll loop — so one bad message doesn't take down the whole batch.

```properties
value.deserializer=org.apache.kafka.common.serialization.ErrorHandlingDeserializer
spring.deserializer.value.delegate.class=io.confluent.kafka.serializers.KafkaAvroDeserializer
```

```java
// Spring Kafka example: failed records get routed to a recoverer instead of crashing
DefaultErrorHandler errorHandler = new DefaultErrorHandler(
    (record, exception) -> sendToDeadLetterTopic(record, exception)
);
```

### Dead-Letter Topic for Bad Payloads

Same pattern as poison-message handling for processing errors — route unparseable bytes to a `*.dlq` topic for inspection rather than blocking the partition or crashing the consumer.

---

## 2.6 Choosing a Format

| Format | Schema enforcement | Size | Human-readable | Best for |
|---|---|---|---|---|
| String/JSON | None (unless paired with JSON Schema + registry) | Larger | Yes | Prototyping, low-volume, debugging ease |
| Avro | Strong (via Schema Registry) | Compact | No | High-throughput production systems, especially with evolving schemas |
| Protobuf | Strong (via Schema Registry) | Compact | No | Teams already using gRPC/Protobuf elsewhere |
| JSON Schema | Strong (via Schema Registry) | Larger | Yes | Want schema safety but need human-readable payloads |

## 2.7 Common Pitfalls

| Pitfall | Consequence |
|---|---|
| Producer/consumer serializer mismatch | `SerializationException`, consumer crashes or gets garbage |
| No Schema Registry, raw JSON in production | Silent breaking changes, no way to catch incompatible producers |
| Renaming a field in Avro without an alias | Old consumers can't read new data |
| Not handling deserialization errors | One bad message can crash or stall the entire consumer |
| Storing full schema in every message (no registry) | Massive payload bloat vs. schema-ID approach |

# 3. Delivery Guarantees in Kafka

Delivery guarantees answer the question: **"If something goes wrong (crash, network failure, retry), what's the worst that can happen to my data — loss, duplication, or neither?"** Kafka supports all three semantics, and which one you get depends entirely on how you configure the producer, broker, and consumer together. There's no single "Kafka default" that's exactly-once out of the box — you have to design for it.

```
Producer → Broker → Consumer
   ↑           ↑          ↑
 acks       replication   commit strategy
```

---

## 3.1 The Three Semantics

| Semantic | Guarantee | Risk |
|---|---|---|
| **At-most-once** | Each event delivered zero or one times | Events can be **lost** |
| **At-least-once** | Each event delivered one or more times | Events can be **duplicated** |
| **Exactly-once** | Each event delivered and processed exactly once | Most complex to achieve, but no loss or duplication |

These semantics apply at **two separate points** in the pipeline — producer→broker, and broker→consumer — and you need to reason about both independently, then combine them.

---

## 3.2 Producer-Side: Delivery to the Broker

### `acks` — How Sure Do You Want to Be?

This is the single most important producer setting for delivery guarantees.

```properties
acks=0     # fire and forget
acks=1     # leader acknowledges
acks=all   # all in-sync replicas acknowledge (aka acks=-1)
```

**`acks=0` — At-most-once**
```
Producer → sends → (doesn't wait for anything) → moves on
```
Fastest, but if the broker never receives it (network drop) or crashes before writing it, the event is silently gone. No retry happens because the producer doesn't even know it failed.

**`acks=1` — Risk of loss on leader failure**
```
Producer → sends → Leader writes to its log → acknowledges
                          │
                    (before followers replicate)
```
If the leader crashes right after acknowledging but before followers replicate the write, and that leader's data is lost, the event is gone even though the producer got a "success" response. This is a narrow but real window.

**`acks=all` — Strongest durability**
```
Producer → sends → Leader writes → waits for ISR (in-sync replicas) to replicate → acknowledges
```
The producer only gets success once all in-sync replicas have the data. Combined with a proper `min.insync.replicas` setting (below), this protects against losing data even if the leader broker dies immediately after.

### `min.insync.replicas` — Enforcing `acks=all` Has Teeth

`acks=all` alone isn't enough — if the ISR (in-sync replica set) has shrunk to just the leader (e.g., other replicas fell behind or are down), "all in-sync replicas" could mean just one broker.

```properties
min.insync.replicas=2   # topic/broker config
```

This means: if fewer than 2 replicas are in sync, the broker **rejects writes** with `NotEnoughReplicasException` rather than pretending it's safe. Common production combo:

```properties
replication.factor=3
min.insync.replicas=2
acks=all
```

This tolerates one broker failure while still guaranteeing durability.

### Retries — Turning Failures Into At-Least-Once

```properties
retries=2147483647
delivery.timeout.ms=120000
```

If a send fails (timeout, broker unavailable), the producer retries automatically. This moves you toward **at-least-once**, because a retry after a lost acknowledgment can result in the same event being written twice.

```
Producer sends event → Broker writes it → ack lost in network →
Producer times out, retries → Broker writes it AGAIN (duplicate!)
```

### `enable.idempotence=true` — Removing Producer-Side Duplicates

This closes the exact gap above. Kafka assigns the producer a unique **Producer ID (PID)** and a **sequence number** per partition. The broker tracks the last sequence number it wrote per PID/partition and silently drops duplicates.

```properties
enable.idempotence=true
```

```
Attempt 1: PID=5, seq=100 → Broker writes it, but ack is lost
Attempt 2 (retry): PID=5, seq=100 → Broker sees seq already written → drops duplicate, returns ack
```

With idempotence on, you get **exactly-once delivery from producer to a single partition** — but this alone doesn't cover consumer processing or writes spanning multiple partitions/topics (that needs transactions, below).

Note: as of modern Kafka versions, `enable.idempotence=true` combined with `acks=all` is effectively the default when you don't override it — but it's good practice to set it explicitly so your durability guarantees are visible in config, not implicit.

---

## 3.3 Consumer-Side: Processing and Committing

Delivery from broker to consumer is only half the story — what really matters for your application is **when you commit the offset relative to when you process the message**.

### Commit-Before-Process — At-Most-Once

```java
consumer.commitSync();      // commit first
process(records);           // then process
```
```
Read event → commit offset → [CRASH] → event never processed
```
If the app crashes after committing but before finishing processing, that event is skipped forever on restart. Rarely what you want — but sometimes acceptable for non-critical telemetry where losing a few data points is fine and you never want to double-process.

### Process-Before-Commit — At-Least-Once (Most Common Default)

```java
process(records);           // process first
consumer.commitSync();      // then commit
```
```
Read event → process event → [CRASH before commit] → 
on restart, re-reads from last committed offset → reprocesses the event
```
This is the standard, safe default for most systems — you never lose an event, but you must design consumers to tolerate reprocessing the same event (idempotency), because duplicates *will* happen eventually.

### Making Consumers Idempotent (Required for Safe At-Least-Once)

Since Kafka's delivery guarantee alone can't prevent reprocessing, the application layer often needs to:

```java
if (!alreadyProcessed(event.getEventId())) {
    applyEvent(event);
    markProcessed(event.getEventId());  // e.g., store in DB with unique constraint
}
```

Common patterns:
- **Idempotent writes** — use `UPSERT` instead of `INSERT`, or unique constraints on `eventId`
- **Deduplication table** — track processed event IDs (with a TTL matching retention) before applying effects
- **Natural idempotency** — e.g., "set balance to X" is idempotent; "add X to balance" is not, unless guarded

---

## 3.4 Exactly-Once Semantics (EOS) — Transactions

True exactly-once processing across the full pipeline (**consume → process → produce**) requires Kafka **transactions**, which tie together a read, a set of writes, and an offset commit into a single atomic unit.

### The Problem Transactions Solve

Without transactions, a "read-process-write" consumer (e.g., a stream processor reading from topic A, transforming, and writing to topic B) can end up in an inconsistent state:

```
Consume from A → process → produce to B → [CRASH before offset commit]
On restart: re-consume from A → produce to B AGAIN → duplicate in B
```

### How Transactions Work

```properties
# Producer
transactional.id=order-processor-1
enable.idempotence=true   # required for transactions
```

```java
producer.initTransactions();

try {
    producer.beginTransaction();

    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
    for (ConsumerRecord<String, String> record : records) {
        var result = process(record);
        producer.send(new ProducerRecord<>("output-topic", result));
    }

    // commit consumer offsets as PART of the same transaction
    producer.sendOffsetsToTransaction(
        getOffsetsToCommit(records), 
        consumer.groupMetadata()
    );

    producer.commitTransaction();
} catch (Exception e) {
    producer.abortTransaction();
}
```

This makes the **output writes** and the **input offset commit** succeed or fail together — atomically. If the app crashes mid-transaction, on restart the transaction is aborted and nothing partial is visible.

### Consumer Isolation Level

For downstream consumers reading from a topic that a transactional producer writes to, this setting controls whether they see uncommitted (potentially aborted) writes:

```properties
isolation.level=read_committed   # only see committed transactional writes
# vs
isolation.level=read_uncommitted # (default) sees everything, including aborted transactions
```

```
Transactional producer writes: [msg1][msg2][msg3] → then ABORTS transaction

read_uncommitted consumer: sees msg1, msg2, msg3 (including the aborted ones!)
read_committed consumer:   sees nothing from this transaction
```

For true exactly-once pipelines, downstream consumers **must** use `read_committed`, or they can observe writes from transactions that later get aborted.

### Scope of EOS

Exactly-once via transactions works cleanly for **Kafka-to-Kafka** pipelines (consume from Kafka, produce to Kafka — this is what Kafka Streams uses internally). If your consumer's side effect is external (e.g., calling a payment API, writing to a non-transactional database), Kafka's transactions **can't make that external call exactly-once** — you still need idempotency at that external system (e.g., idempotency keys on the API call, unique constraints in the DB).

```
Kafka → Kafka:          transactions give true exactly-once
Kafka → External system: still needs idempotent writes at the external system
```

## 3.5 Putting It Together — Common Configurations

| Goal | Producer config | Consumer config |
|---|---|---|
| **Max speed, tolerate loss** (e.g., metrics, logs) | `acks=0` | commit-before-process |
| **Standard safe default** (most business systems) | `acks=all`, `enable.idempotence=true`, `min.insync.replicas=2` | process-before-commit + idempotent consumer logic |
| **True exactly-once** (Kafka-to-Kafka pipelines) | `acks=all`, `enable.idempotence=true`, `transactional.id=...` | `isolation.level=read_committed`, offsets committed via transaction |

## 3.6 Common Pitfalls

| Pitfall | Consequence |
|---|---|
| `acks=1` assumed to be "safe enough" | Narrow window of data loss on leader failure right after ack |
| `acks=all` without `min.insync.replicas` | ISR can shrink to 1 broker, silently weakening the guarantee |
| Retries enabled without idempotence | Duplicate writes on every retried send |
| Auto-commit (`enable.auto.commit=true`) with slow processing | Offset can commit before processing finishes → silent event loss on crash |
| Treating "exactly-once" as fully automatic | Still need idempotent handling for any non-Kafka side effects |
| `read_uncommitted` on a transactional pipeline | Downstream sees data from transactions that later abort |

## 3.7 Analogy

Think of `acks` like requesting a certified mail receipt: `acks=0` is dropping a letter in a mailbox and walking away (no proof it arrived); `acks=1` is getting a signature from the first person at the door (but they might not have told the rest of the household yet); `acks=all` is getting a signature from everyone who's supposed to be home *before* you consider it delivered. Idempotence is like writing a unique tracking number on every letter, so if the postal service accidentally delivers your resend, the recipient recognizes it and just throws away the duplicate instead of opening it twice.

# 4. Fine-Tuning Latency/Throughput in Kafka

Latency and throughput are usually a **trade-off dial**, not two things you maximize simultaneously. Batching more data together increases throughput (fewer, bigger network round trips) but increases the time any individual message waits before being sent — hurting latency. Tuning Kafka is mostly about deciding where on that dial your workload needs to sit, then adjusting producer, broker, and consumer settings to match.

```
Low latency  ◄───────────────────────► High throughput
(small, frequent batches)      (large, infrequent batches)
```


## 4.1 Producer-Side Tuning

### `batch.size` and `linger.ms` — The Core Trade-off

The producer buffers records per partition and sends them as a batch once either the batch fills up or `linger.ms` elapses — whichever comes first.

```properties
batch.size=16384      # default: 16KB — max bytes per batch, per partition
linger.ms=0           # default: send immediately, don't wait to fill the batch
```

**For low latency:**
```properties
linger.ms=0            # send as soon as possible, don't wait around
batch.size=16384        # keep default or smaller
```
```
Event arrives → sent almost immediately, batch mostly empty
```

**For high throughput:**
```properties
linger.ms=20            # wait up to 20ms to accumulate more records
batch.size=65536        # 64KB — larger batches = fewer requests, better compression
```
```
Events arrive → buffered for up to 20ms → sent as one larger batch
```

Even a small `linger.ms` (5–20ms) can dramatically increase throughput under load, because it lets many records ride in a single network request instead of one request per record — the added latency per message is often negligible compared to the throughput gain.

### Compression — Trade CPU for Network/Disk

```properties
compression.type=none    # default
compression.type=lz4     # good balance of speed and compression ratio
compression.type=snappy  # fast, moderate compression
compression.type=zstd    # best compression ratio, slightly more CPU
compression.type=gzip    # highest compression, slowest — rarely worth it for streaming
```

Compression happens on the **whole batch**, not per-record — so larger batches (higher `batch.size`/`linger.ms`) compress more effectively. This is one reason batching and compression tuning go together.

```
Uncompressed batch: 64KB → sent over network
Compressed (lz4):   ~20KB → sent over network → less bandwidth, more producer CPU
```

For high-throughput pipelines, `lz4` or `zstd` are common defaults — they meaningfully cut network and broker disk I/O with modest CPU cost.

### Buffer Memory

```properties
buffer.memory=33554432   # default: 32MB total across all partitions
```

If producers generate data faster than the broker can absorb it, this buffer fills up and `send()` starts blocking (up to `max.block.ms`) or throwing. For high-throughput producers, increasing this alongside `batch.size` avoids unnecessary backpressure.

### `acks` Affects Latency Too

This was covered under Delivery Guarantees, but it directly impacts latency:

```
acks=0    → fastest, no wait for any acknowledgment
acks=1    → waits for leader write (moderate latency)
acks=all  → waits for ISR replication (highest latency, safest)
```

If you need `acks=all` for durability but latency is still a concern, the lever to pull is usually `min.insync.replicas` and replica placement (e.g., same-rack replicas) rather than dropping `acks`.

### Number of In-Flight Requests

```properties
max.in.flight.requests.per.connection=5   # default
```

Higher values let the producer pipeline more requests without waiting for each to be acknowledged — improving throughput. Note: if `enable.idempotence=true` (recommended), Kafka guarantees ordering even with up to 5 in-flight requests, so you get both throughput and correctness.


## 4.2 Consumer-Side Tuning

### `fetch.min.bytes` and `fetch.max.wait.ms` — Consumer's Version of Batching

The broker can either respond to a fetch request immediately or wait to accumulate more data — controlled from the consumer side.

```properties
fetch.min.bytes=1          # default — respond as soon as any data is available
fetch.max.wait.ms=500      # default — max time to wait if fetch.min.bytes isn't met
```

**For low latency:**
```properties
fetch.min.bytes=1
fetch.max.wait.ms=100
```
Broker responds almost immediately, even with just one small event available.

**For high throughput:**
```properties
fetch.min.bytes=50000       # wait until 50KB is available
fetch.max.wait.ms=500       # or up to 500ms, whichever first
```
```
Consumer requests fetch → broker waits until 50KB accumulates OR 500ms passes → responds with a bigger batch
```
Fewer, larger fetch requests = less network overhead per event = higher throughput, at the cost of individual events waiting slightly longer before being delivered.

### `max.poll.records` and `fetch.max.bytes`

```properties
max.poll.records=500        # default — max records returned per poll() call
fetch.max.bytes=52428800    # default: 50MB — max data per fetch across all partitions
```

Larger values mean fewer `poll()` cycles for the same volume of data (higher throughput), but each batch takes longer to process, which risks tripping `max.poll.interval.ms` if processing per record is slow — so these two need to be tuned together.

### Consumer Parallelism — Partitions and Threads

Throughput on the consume side is fundamentally capped by **partition count**, since only one consumer in a group can read a given partition at a time.

```
Want 3x consumer throughput? Need ≥3 partitions AND ≥3 consumer instances in the group.
```

If you have more consumers than partitions, the extras sit idle — adding threads or instances beyond the partition count doesn't help. Increasing partitions is often the highest-leverage throughput change, but it has knock-on effects (rebalance time, more open file handles on brokers, and it can't be undone).

### Prefetching Effect

Kafka consumers prefetch data in the background while your app processes the previous batch, so well-tuned fetch settings can hide most of the network round-trip latency behind processing time — this is largely automatic, but benefits from `fetch.min.bytes`/`max.wait.ms` being reasonably sized rather than left at extremes.

---

## 4.3 Broker-Side Tuning

### Number of Network/IO Threads

```properties
num.network.threads=3     # handles network requests
num.io.threads=8          # handles disk I/O
```

Under-provisioned threads become a bottleneck under high load regardless of how well producers/consumers are tuned — a common cause of throughput ceilings that looks like a client-side problem but isn't.

### Log Segment and Flush Settings

```properties
log.segment.bytes=1073741824     # 1GB per segment file
log.flush.interval.messages=...  # how often to force fsync (usually left to OS page cache)
```

Kafka relies heavily on the OS page cache for performance rather than forcing frequent fsyncs — for most workloads, leaving flush settings at defaults and trusting replication (via `acks=all`) for durability outperforms forcing disk syncs on every write.

### Replication Throughput

```properties
num.replica.fetchers=4    # threads used for inter-broker replication
```

If replication can't keep up with the write rate, the ISR shrinks (replicas fall behind and get marked out-of-sync), which — combined with `min.insync.replicas` — can start rejecting producer writes even though the leader itself is healthy.

---


## 4.4 Network and Batch Size at the OS Level

```properties
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
```

On high-throughput, high-latency networks (e.g., cross-region replication), increasing these OS-level socket buffers is a common but easy-to-miss lever — small buffers cap throughput regardless of how well application-level batching is tuned.

---

## 4.5 Common Tuning Profiles

| Use case | Key settings |
|---|---|
| **Real-time (e.g., fraud detection, chat)** | `linger.ms=0`, `fetch.min.bytes=1`, small `batch.size`, `acks=1` (if durability trade-off acceptable) |
| **High-throughput ingestion (e.g., clickstream, logs)** | `linger.ms=20-50`, large `batch.size` (64KB+), `compression.type=lz4`/`zstd`, large `fetch.min.bytes` |
| **Durable + high throughput (e.g., financial transactions)** | `acks=all`, `min.insync.replicas=2`, larger batches + compression to offset the `acks=all` latency cost |

---

## 4.6 Measuring Before Tuning

Tuning blind is a common mistake — always tune against real metrics, not assumptions:

| Metric | What it tells you |
|---|---|
| `record-send-rate` / `records-consumed-rate` | Actual throughput |
| `request-latency-avg` (producer) | End-to-end send latency |
| `records-lag-max` (consumer) | Whether consumers are keeping up |
| `batch-size-avg` (producer) | Whether `linger.ms`/`batch.size` are actually being utilized, or requests are going out mostly empty |
| Broker `RequestQueueSize`, disk I/O metrics | Whether the broker itself is the bottleneck, not the client config |

A very common anti-pattern: tuning `linger.ms` and `batch.size` up for throughput, but traffic is bursty and low-volume, so batches almost never fill — meaning you've added latency for zero throughput benefit. Check `batch-size-avg` against your configured `batch.size` to see if batching is actually kicking in.

---

## 4.7 Common Pitfalls

| Pitfall | Consequence |
|---|---|
| `linger.ms=0` under high load | Many small requests, wasted network overhead, lower throughput than necessary |
| Large `linger.ms` on bursty/low-volume traffic | Added latency with no real batching benefit |
| Increasing consumer threads beyond partition count | Extra consumers sit idle, no throughput gain |
| `acks=all` blamed for "Kafka is slow" without checking `min.insync.replicas`/replica health | Root cause is often a lagging/unhealthy replica, not the acks setting itself |
| Compression left off in high-volume topics | Unnecessary network and disk I/O cost |
| Tuning client-side only, ignoring broker thread/disk config | Broker becomes the bottleneck regardless of client tuning |

## 4.8 Analogy

Think of `linger.ms`/`batch.size` like a shuttle bus deciding when to leave the station: leave the moment one passenger boards (`linger.ms=0`) and you get people to their destination fast, but you're running mostly-empty buses constantly — expensive and inefficient at scale. Wait until the bus is full or a timer expires (`linger.ms=20`, larger `batch.size`) and each trip carries more people per unit of fuel (network overhead), but the first passenger who boarded waits a bit longer than they would otherwise. Neither is "correct" — it depends whether your priority is getting each individual passenger there fastest, or moving the most passengers per hour.

