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

# 4. Fine Tuning Latency/Throughput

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



