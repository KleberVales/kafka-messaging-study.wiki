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

### Resumo para Levar no Projeto

Summary to Take with You to the Project

Construir e implantar uma aplicação Kafka Streams segura é um processo em três passos:

- **Configurar o Cliente** com as propriedades de segurança (SSL, SASL) para estabelecer uma ligação criptografada e autenticada .

- **Configurar o Cluster** com as ACLs mínimas necessárias para que o application.id da sua aplicação possa operar (ler inputs, escrever outputs, gerir os seus tópicos internos) .

- **Assegurar o Ambiente de Execução**, protegendo as credenciais e garantindo que os artefactos de segurança (certificados) estão disponíveis de forma segura para a aplicação .


# Fault-tolerant Applications for Real-time Filtering


# Transformation



# Enrichment



# Aggregation


# Joins



# Windowed Operations

