# 1. building robust clients

# 2. Handling Serialization

# 3. Delivery Guarantees

# 4. Fine Tuning Latency/Throughput

---

||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||

---

# 1. Building Robust Clients in Kafka

"Robust" here means your producer and consumer survive real-world failure conditions — broker restarts, network blips, rebalances, slow consumers, poison messages — without losing data, crashing silently, or getting stuck. This is less about the happy path and more about defensive engineering.

---

## 1.1 Robust Producers

### 1.1.1 Handle Errors on Every Send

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

### 1.1.2 Retry Configuration — Let the Client Do the Work

Kafka producers have built-in retry logic. Don't roll your own retry loop on top unless you have a specific reason — it's easy to create duplicate sends by accident.

```properties
retries=2147483647          # effectively "retry until delivery.timeout.ms expires"
delivery.timeout.ms=120000  # total time allowed for a record to be acknowledged
retry.backoff.ms=100        # wait between retries
```

`delivery.timeout.ms` is the real safety net — it bounds how long the client will keep retrying before giving up and calling your error callback.

### 1.1.3 Idempotent Producer — Avoid Duplicate Writes on Retry

Without idempotence, a retry after a lost acknowledgment can write the same event twice.

```properties
enable.idempotence=true
```

This makes the producer attach a sequence number per partition, so the broker can silently drop duplicates caused by retries. As of recent Kafka versions, this is **on by default** when you don't explicitly disable it — but it's worth setting explicitly so it's clear in your config.

### 1.1.4 Handle Non-Retryable Errors Explicitly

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

### 1.1.5 Graceful Shutdown — Don't Lose In-Flight Messages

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

### 1.1.6 Backpressure — Don't Let the Buffer Fill Silently

If the broker is slow and you keep calling `send()`, the producer's internal buffer (`buffer.memory`) can fill up, causing `send()` to block or throw `BufferExhaustedException`. Monitor this rather than being surprised by it:

```properties
buffer.memory=33554432     # total memory for unsent records
max.block.ms=60000         # how long send() blocks before throwing, once buffer is full
```

---

## 1.2 Robust Consumers

### 1.2.1 Never Let an Exception Kill the Poll Loop Silently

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

### 1.2.2 Handle "Poison Messages"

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

### 1.2.3 Manual Offset Commits for Safety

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

### 1.2.4 Handle Rebalances Gracefully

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

### 1.2.5 Avoid Long Processing Times Inside `poll()`

If processing a batch takes longer than `max.poll.interval.ms`, Kafka assumes the consumer is dead and triggers a rebalance — even though it's just slow.

```properties
max.poll.interval.ms=300000   # increase if processing is inherently slow
max.poll.records=100          # or reduce batch size instead
```

For genuinely slow processing (e.g., calling a slow external API per message), consider offloading work to a thread pool rather than doing it inline in the poll loop — but be careful to commit offsets only after that async work actually completes.

### 1.2.6 Graceful Shutdown

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    running = false;
    consumer.wakeup();   // interrupts a blocked poll() call safely
}));
```

`wakeup()` is the correct way to break a consumer out of `poll()` — it throws a `WakeupException` that you catch and treat as a clean shutdown signal (see the poll loop example above).

---

## 1.3 Cross-Cutting Concerns for Both

### 1.3.1 Health Checks and Monitoring

Track metrics that reveal problems before they become outages:

| Metric | Warns you about |
|---|---|
| `records-lag-max` (consumer) | Consumer falling behind — approaching data loss on retention expiry |
| `request-latency-avg` (producer) | Broker or network slowness |
| Error/retry rate | Systemic issues vs. one-off blips |
| `consumer group rebalance rate` | Unstable consumers (crashing/restarting frequently) |

### 1.3.2 Connection and Timeout Configuration

```properties
request.timeout.ms=30000
session.timeout.ms=10000       # consumer: how long before broker considers it dead
heartbeat.interval.ms=3000     # consumer: should be ~1/3 of session.timeout.ms
reconnect.backoff.ms=50
reconnect.backoff.max.ms=1000
```

Setting `session.timeout.ms` too low causes unnecessary rebalances under minor load spikes; too high delays detecting a genuinely dead consumer.

### 1.3.3 Testing for Robustness

A client isn't "robust" until it's been tested against failure, not just the happy path:

- Kill a broker mid-send — does the producer retry and recover, or hang?
- Kill a consumer mid-batch — does reprocessing on restart stay idempotent?
- Feed a malformed message — does it go to the DLQ, or does it wedge the consumer?
- Simulate slow consumer processing — does it trigger unwanted rebalances?



