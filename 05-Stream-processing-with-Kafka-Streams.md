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

### Kafka Streams vs. "Pure" Consumers/Producers

It is important to distinguish Kafka Streams from standard Apache Kafka producers and consumers:

- **Standard Producers/Consumers:** These are great for moving data from point A to point B or for implementing simple consumption logic, where each message is processed in isolation and without memory of previous messages. Parallelism and state management are left entirely to the developer.

- **Kafka Streams:** Builds on top of producers/consumers to provide a higher layer of abstraction. It automatically manages parallelism, state (fault-tolerant), and provides a rich DSL for expressing complex processing logic (joins, aggregations, windows) with few lines of code. All this works as an integrated library in your application, without the need for a dedicated processing cluster.


# Building and deploying secure

<p align="justify"> Building and deploying a Kafka Streams application securely means going beyond processing logic and incorporating security measures to protect the data and the pipeline itself. A secure deployment ensures the confidentiality (data unreadable to interceptors), integrity (data not altered during transit), and authenticity (only authorized applications communicate) of the entire system.</p>

Security is applied in three main layers, which work in an integrated way:

- **Encryption in Transit:** Protects data while it travels between your Kafka Streams application and the Kafka brokers.

- **Authentication:** Verifies the identity of your client application to the Kafka cluster.

- **Authorization:** Defines the specific operations (read, write, create topics) that your authenticated application is permitted to perform.

The diagram below illustrates how these layers relate in a secure Kafka Streams application:

### 1. Cryptography in Transit and Mutual Authentication (TLS/SSL)

The first step towards secure communication is establishing an encrypted and authenticated channel between the client (Kafka Streams) and the server (Kafka brokers). This is typically done using the TLS/SSL protocol.

- **How it works:** The Kafka Streams application and brokers exchange digital certificates to establish a secure connection. In addition to encrypting data, this process can authenticate both parties (mutual authentication or mTLS), ensuring that the client is who they claim to be.

- **Practical Configuration:** To enable SSL encryption and client authentication, you need to configure the Kafka Streams application with a set of specific properties that point to the keystore and truststore files.

### 2. Alternative Authentication with SASL

In addition to SSL, Kafka offers the SASL (Simple Authentication and Security Layer) framework for authentication, which can be used with or without encryption (SASL_PLAINTEXT or SASL_SSL).

### 3. Authorization with Access Control Lists (ACLs)

After the application is authenticated, the Kafka cluster uses ACLs (Access Control Lists) to authorize the operations it can perform. A Kafka Streams application is not a simple consumer/producer; it manages internal topics and consumption groups, so its permission needs are specific.

The fundamental security principle is the principle of least privilege: grant the application only the permissions strictly necessary to function.

### Summary to Take with You to the Project

Summary to Take with You to the Project

Building and deploying a secure Kafka Streams application is a three-step process:

- **Configure the Client** with security properties (SSL, SASL) to establish an encrypted and authenticated connection.

- **Configure the Cluster** with the minimum ACLs required so that your application's application.id can operate (read inputs, write outputs, manage its internal topics).

- **Secure the Execution Environment**, protecting credentials and ensuring that security artifacts (certificates) are securely available to the application.


# Fault-tolerant Applications for Real-time Filtering

At its simplest, real-time filtering means consuming a stream of events and deciding, based on some criteria, whether to keep an event (send it to an output topic) or discard it.

A fault-tolerant version of this means that if your application crashes, restarts, or if there is a network issue, you will not lose data, and you will not process the same data twice. The application should resume filtering exactly where it left off.

### 1. The Challenge: Stateful vs. Stateless Filtering

Not all filtering is the same. The level of complexity for fault tolerance depends on whether the filter needs memory.

- Stateless Filtering (Easy):

    - Example: "Filter out all transactions under $100."

    - Why it's easy: The application doesn't need to remember anything from one message to the next. If it crashes and restarts, it just starts reading new messages.

    - Fault Tolerance: Relies mainly on Kafka's consumer offsets (saving its place in the log).

- Stateful Filtering (Harder - Requires True Fault Tolerance):

    - Example: "Only allow a user to make 5 transactions per hour. Block the 6th one." or "Filter out duplicate events based on an ID."

    - Why it's hard: The application must remember how many transactions a user has already made in the past to decide if the current transaction should be allowed. This memory is called State.

    - Fault Tolerance: If the application crashes, it cannot lose that memory (the count per user), or it will incorrectly allow transactions that should be blocked.

### 2. How Kafka Streams Enables Fault-Tolerant Filtering

Kafka Streams is the ideal tool for this because it bakes fault tolerance into its DNA, especially for stateful operations. Here is how the architecture works for a fault-tolerant filter:

**A. The Local State Store (RocksDB)**

When you write a filter that needs to remember past events (like a deduplication filter), Kafka Streams stores that data in a Local State Store (usually an embedded RocksDB database inside your application).

- Scenario: To filter duplicates, the State Store keeps a list of "Event IDs" it has already seen.

- The Risk: If this data is only stored locally on the machine running the app, and that machine dies, the memory is lost.

**B. The Changelog Topic (The Kafka Backup)**

This is the magic of fault tolerance. For every stateful operation, Kafka Streams automatically creates a separate, internal Kafka topic called a Changelog Topic.

- How it works: Every time the application updates its local state (e.g., adds a new "Event ID" to the store), it writes that change to the Changelog topic in Kafka.

- The Result: The application's memory is backed up in Kafka. The local RocksDB is just a fast "cache" of the truth, but the truth is durable in the Changelog topic.

**C. The Recovery Process (Failover)**

If the application instance crashes:

- Restart / Reassignment: Kafka detects the failure. The application (or a new instance) restarts, or the work is reassigned to another running instance.

- Restore from Changelog: The new instance reads the Changelog topic to rebuild the exact state it needs.

- Resume Processing: Once the state is restored, the application resumes filtering from the exact offset where the crash happened.


# Transformation



# Enrichment



# Aggregation


# Joins



# Windowed Operations

