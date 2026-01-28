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

Each partition can be served by a different broker, allowing:

    * Read parallelism (multiple consumers)

    * Write parallelism (multiple producers)





