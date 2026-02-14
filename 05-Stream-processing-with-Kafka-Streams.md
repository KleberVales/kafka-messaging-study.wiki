# Kafka Streams

Kafka Streams is a Java library for building real-time stream processing applications on top of Apache Kafka.
You can think of Kafka as the messaging system (the highway that transports the data) and Kafka Streams as the processing application (the vehicles that transform the data along the way).

The table below summarizes the main features and components of Kafka Streams:

Component/Concept | Description | Benefit/Function
-- | -- | --
Client Library | It's a Java/Scala library that integrates directly into your application. | Simple implementation; does not require a separate processing cluster.
Processing Topology | It is a graph that defines the processing logic, composed of processors (nodes) connected by streams (edges). | Logical abstraction of the data flow; allows complex operations.
Source Processor | A special processor that consumes data directly from one or more Kafka topics. | Data entry point into the topology.
Sink Processor | A special processor that sends processed data to a specific Kafka topic. | Exit point for processed data.
KStream | Represents a stream of moving data records, a "river" of events. Each record is an immutable key-value pair. | Ideal for processing each event individually (e.g., filtering, transformation).
KTable | Represents the current state of a data stream, like a "table" in a database, where each key has a single value (the most recent one). | Perfect for operations that require knowledge of the current state (e.g., joins, aggregations).
State Store | Local storage (e.g., RocksDB) that allows the application to maintain and query state. This state is fault-tolerant, being replicated in a Kafka topic. | Enables stateful operations such as aggregations and time windows.
Time | Support for different time concepts: event-time (when the event occurred), processing-time (when it is processed), and ingestion-time (when it arrives at Kafka). | Essential for time-based processing (e.g., windows) with precision.
Processing Guarantees | Offers exactly-once semantics, ensuring that each record is processed only once, even in case of failures. | Consistency and reliability of results, essential for critical use cases.

### Architecture and Parallelism

A Kafka Streams application is not a monolithic block. Its architecture is designed to scale horizontally transparently:

- **Tasks:** The logical topology is divided into multiple tasks. The maximum number of tasks is generally determined by the number of partitions of the input topics. Each task processes a subset of the data independently.

- **Instances and Threads:** You can run multiple instances of your application (for high availability and scalability), and each instance can have multiple stream threads. Kafka Streams automatically balances the task assignment between the available threads and instances. If you add more instances, the work is redistributed (rebalancing).


# Building and deploying secure


# Fault-tolerant Applications for Real-time Filtering


# Transformation



# Enrichment



# Aggregation


# Joins



# Windowed Operations

