# topics

Topics are categories or names of data streams where messages are stored and published. They are the fundamental unit of data organization in Kafka.

### Characteristics of the Topics:

- Unique Identifier: Each topic has a unique name in the Kafka cluster, used to produce and consume messages.

- Immutability of Messages: Once written, messages in a topic cannot be changed (they are append-only).

- Partitioning:

   - A topic is divided into partitions to allow for parallelism and scalability.

   - Each partition is an ordered and immutable sequence of messages.

   - Messages within a partition have a unique offset (incremental ID).

- Replication:

   - Partitions are replicated across multiple brokers (Kafka servers) for fault tolerance.

   - One replica is the leader (receives and handles requests), the others are safeguards.

### How it works:

**Producers:** Publish messages to a topic (specifying the partition or using a key to define the partition).

**Consumers:** Read messages from a topic, partition by partition, starting from a specific offset.

### Basic Commands (Kafka CLI):

```bash

# Create a topic
kafka-topics.sh --create --topic meu_topico --partitions 3 --replication-factor 2

# List topics
kafka-topics.sh --list

# Describe a topic
kafka-topics.sh --describe --topic meu_topico

```

# Partitions in Kafka

Partitions are one of Kafka's most important features, responsible for its scalability and performance.\ 
Partitions are subdivisions of a Kafka topic. Each topic can be divided into multiple partitions, which are:

- Parallelism units for reading and writing

- Ordered and immutable sequences of messages

- Stored in different brokers for distribution

### Technical Specifications

- Data Structures

```text

Topic: "sales"
├── Partition 0: [msg0, msg1, msg2, ...]
├── Partition 1: [msg0, msg1, msg2, ...]
└── Partition 2: [msg0, msg1, msg2, ...]

```

Each message has a unique offset within the partition.

- Guaranteed Order

    - Within a partition: Guaranteed order (FIFO)

    - Between partitions: No global order guarantee

- Horizontal Scalability

Each partition can be served by a different broker, allowing: Read parallelism (multiple consumers), Write parallelism (multiple producers)

### Como Funciona a Distribuição

**Producer → Partition**

```java

// Example: Producer deciding on the partition
KafkaProducer producer = new KafkaProducer(props);

// If a key is specified → Deterministic partitioning
ProducerRecord record = new ProducerRecord("topic", "chave", "valor");
// Hash da chave determina a partição

// No key → Round-robin between partitions
ProducerRecord record = new ProducerRecord("topic", "valor");

```

**Consumer → Partition**

```java

// Each consumer in a group consumes from specific partitions
// Example: 3 partitions, 2 consumers in the same group
Consumer A: Partitions 0, 1
Consumer B: Partition 2

```

# Producers in Kafka

Producers are applications/components responsible for publishing (writing) messages to Kafka topics. They are the data source in the Kafka ecosystem.

### Main Function

Send messages/logs to specific topics in the Kafka cluster.

```java

// Basic example of a producer
ProducerRecord<String, String> record = new ProducerRecord<>("meu-topico", "chave", "valor");
producer.send(record);

```

### Producer Architecture

**Internal Components:**

```text

[Applicação] → [Producer] → [Buffer de Mensagens] → [Sender Thread] → [Kafka Broker]
       ↓              ↓              ↓                    ↓
  Cria mensagem   Serializa    Acumula em lote   Envia para partição

```

**Workflow:**

- Record creation with topic, key, and value

- Data serialization

- Partitioning (decides which partition to send to)

- Batching (grouping into batches)

- Asynchronous sending to the lead broker

### Main Settings

**Required Settings**

```java

Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");  // Endpoints Kafka
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

```

**Performance Settings**

```java

// Lot size (default: 16384 bytes)
props.put("batch.size", 32768);

// Maximum waiting time to form batches (ms)
props.put("linger.ms", 5);  // default: 0

// Total memory buffer (default: 33554432 = 32MB)
props.put("buffer.memory", 67108864);

// Compression (none, gzip, snappy, lz4, zstd)
props.put("compression.type", "snappy");

```

**Reliability Settings**

```java

// Acks (confirmação de recebimento)
props.put("acks", "all");  // "0", "1", ou "all"

// Number of attempts in case of failure
props.put("retries", 3);

// Request timeout (ms)
props.put("request.timeout.ms", 30000);

```

# Consumers in Kafka

Consumers are applications that read/process messages from Kafka topics. They are responsible for subscribing to topics, consuming messages, and keeping track of what has already been processed.

### Main Function

Read messages from Kafka threads, process them, and keep track of progress (offsets).

```java

// Basic example of a consumer
KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
consumer.subscribe(Arrays.asList("meu-topico"));

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        System.out.printf("Consumido: key=%s, value=%s, partition=%d, offset=%d%n",
            record.key(), record.value(), record.partition(), record.offset());
    }
}

```

### Consumer Architecture

**Internal Components:**

```java

[Kafka Broker] → [Fetcher Thread] → [Buffered Records] → [Application Logic]
       ↓                ↓                    ↓                    ↓
   Partições        Busca mensagens     Armazena em buffer    Processa dados

```

**Workflow:**

- Subscribe to one or more topics

- Poll to retrieve messages

- Message processing

- Commit processed offsets

**Consumer Groups - Fundamental Concept**

What are they?

- A logical group of consumers that work together.

- Each partition is consumed by only ONE consumer in the group.

- Allows for horizontal scalability.

**Examples:**

```text

Topic "sales" with 3 partitions

Scenario 1: 1 consumer group com 1 consumer
┌─────────────┐
│ Consumer A  │ → Lê Partições 0, 1, 2
└─────────────┘

Scenario 2: 1 consumer group com 3 consumers
┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│ Consumer A  │  │ Consumer B  │  │ Consumer C  │
│ Partição 0  │  │ Partição 1  │  │ Partição 2  │
└─────────────┘  └─────────────┘  └─────────────┘

Scenario 3: 1 consumer group com 4 consumers (1 fica ocioso)
┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│ Consumer A  │  │ Consumer B  │  │ Consumer C  │  │ Consumer D  │
│ Partição 0  │  │ Partição 1  │  │ Partição 2  │  │   (ocioso)  │
└─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘

```

### Main Settings

- Required Settings

```java

Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("group.id", "meu-grupo");  // Identificador do grupo
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

```

- Behavior Settings

```java

// Start-up strategy (earliest, latest, none)
props.put("auto.offset.reset", "earliest");

// Automatic commit (true/false)
props.put("enable.auto.commit", true);
props.put("auto.commit.interval.ms", 5000);  // A cada 5 segundos

// Maximum size per poll
props.put("max.poll.records", 500);  // Default: 500
props.put("max.partition.fetch.bytes", 1048576);  // 1MB per partition

```

- Balancing Settings

```java

// Interval between polls (avoids group exclusion)
props.put("max.poll.interval.ms", 300000);  // 5 minutes

// Time to consider consumer dead
props.put("session.timeout.ms", 10000);  // 10 seconds

// Interval between heartbeats
props.put("heartbeat.interval.ms", 3000);  // 3 seconds

```

# Basic Event‑Stream Design

Basic Event-Stream Design is an architectural pattern where system components communicate by sending and consuming asynchronous events, typically using a platform like Apache Kafka. It is the foundation of Event-Driven Architecture (EDA).


### Central Concept

```text

Componente A → [Evento] → Message Broker → Componente B (reage ao evento)
     ↓                              ↓
  Produz evento                Consome evento

```

### Fundamental Elements

**Event**

```json

{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "ORDER_CREATED",
  "timestamp": "2024-01-28T10:30:00Z",
  "source": "orders-service",
  "version": "1.0",
  "payload": {
    "order_id": "ORD-12345",
    "customer_id": "CUST-987",
    "amount": 299.99,
    "items": [
      {"product_id": "P-001", "quantity": 2}
    ]
  }
}

```

- Characteristics of a good event:

   - Atomicity: Represents something that happened

   - Immutable: Never changes after creation

   - Self-contained: Has all the necessary data

   - Unique namespace: Unique event type in the system

**Basic Topology**

```text

┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Producer  │────▶│    Topic    │────▶│   Consumer  │
│  (Source)   │     │ (Event Log) │     │  (Sink)     │
└─────────────┘     └─────────────┘     └─────────────┘

```

### Basic Design Patterns

**1. Single Producer → Single Consumer**

```text

[Serviço A] → [Event: User Created] → [Serviço B]

```

Use: Simple point-to-point communication.


**2. Single Producer → Multiple Consumers**

```text

              ┌───▶ [Serviço B: Envia email]
[Serviço A] ──┼───▶ [Serviço C: Atualiza cache]
              └───▶ [Serviço D: Cria analytics]

```

Use: Broadcasting events to multiple stakeholders.

**3. Fan‑In (Multiple Producers → Single Consumer)**

```text

[Serviço A] ───┐
               │
[Serviço B] ───┼───▶ [Serviço C: Aggregate Service]
               │
[Serviço D] ───┘

```







