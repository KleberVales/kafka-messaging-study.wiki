# building and deploying secure

Security is a fundamental aspect when building and deploying stream processing applications with Kafka Streams. Since these applications handle real-time and often critical data, ensuring confidentiality, integrity, and availability is essential.

### Key pillars of security

- Authentication

   - Ensure that only authorized clients (producers, consumers, stream processors) can connect to the Kafka cluster.

   - Common methods: SASL/PLAIN, SASL/SCRAM, Kerberos, OAuth 2.0.

- Authorization

   - Control which operations each client can perform (read, write, create topics).

   - Implemented via ACLs (Access Control Lists) in Kafka.

- Cryptography

   - In transit: use of TLS/SSL to protect data traveling between brokers, producers, and consumers.

   - At rest: encryption on broker disks to protect stored data.

- Data integrity

   - Ensuring that messages are not altered or corrupted during transport.

   - TLS also helps validate integrity with certificates.

### Best practices for building secure applications.

- Configure SSL/TLS on all communication channels.

- Use SASL/SCRAM or OAuth for robust authentication.

- Define granular ACLs to limit access to only what is necessary.

- Avoid hardcoded credentials → use secret managers (Vault, AWS Secrets Manager).

- Monitor security logs and configure alerts for suspicious access.

- Test the application in isolated environments before production.

### Best practices for deploying to production.

- Network isolation: Placing brokers and applications on private networks, with firewalls and VPNs.

- Credential and certificate rotation: Updating periodically to reduce risks.

- Observability: Collecting security metrics (login attempts, authentication failures).

- Secure scalability: When scaling horizontally, ensuring that new instances automatically receive secure configurations.

- Compliance: Following applicable security standards (LGPD, GDPR, PCI-DSS).

# Fault-tolerant Applications for Real-time Filtering

In stream processing systems using Kafka Streams, fault tolerance is essential to ensure that real-time data processing continues to function even in the face of problems such as instance crashes, network failures, or data corruption.

### Key concepts

- **Fault tolerance:** the application's ability to continue operating correctly even when parts of the system fail.

- **Real-time filtering:** the process of selecting, transforming, or discarding real-time events based on defined rules.

### Fault tolerance mechanisms in Kafka Streams

- Stateful processing with RocksDB

   - Local states (e.g., counts, aggregations) are stored in RocksDB.

   - These states are replicated in changelogs on Kafka topics, allowing recovery in case of failure.

- Automatic rebalancing

   - When an instance fails, its tasks are redistributed to other active instances.

   - Ensures continuity without manual intervention.

- Exactly-once processing

   - Kafka Streams supports exactly-once delivery semantics, preventing duplication or loss of events during failures.

- Checkpointing and Recovery

   - States are periodically recorded in internal topics.

   - Upon restart, the application rebuilds its state from these checkpoints.

### Strategies for real-time filtering applications

- Idempotency

   - Ensure that filtering operations can be reapplied without side effects.

   - Example: discard duplicate events based on a unique key.

- Use of Dead-Letter Topics (DLQ)

   - Invalid or unprocessable events are sent to a separate topic.

   - Prevents failures in specific data from interrupting the flow.

- Horizontal Scalability

   - Run multiple instances of the application to distribute load and increase resilience.

- Monitoring and Alerting

   - Integrate Kafka Streams metrics (latency, throughput, failures) into observability systems.

   - Detect and react quickly to failures.

# Transformation

In Kafka Streams, transformation means applying operations to events flowing in real time, modifying, enriching, or reorganizing data according to business rules. It is one of the pillars of stream processing, allowing applications to convert raw data into useful information.

### Types of transformations

- **Map**

    - Transforms each record into another record.

    - Example: convert a text field to uppercase.

- **FlatMap**

    - An input record can generate multiple output records.

    - Example: splitting a sentence into several words.

- **Filter**

    - Removes records that do not meet a condition.

    - Example: discarding transactions below a minimum value.

- **GroupBy / Aggregate**

    - Groups records by key and applies aggregation functions.

    - Example: summing sales by region.

- **Join**

    - Combines different streams or tables (KTable).

    - Example: joining transaction data with customer data.

- **Branch**

    - Divides a stream into multiple flows based on conditions.

    - Example: separating approved and rejected orders.

### Stateful vs. Stateless Transformations

- Stateless: do not depend on history or state (e.g., map, filter).

- Stateful: depend on maintaining local state (e.g., aggregate, join).

- They use RocksDB to store state and changelogs in Kafka topics for recovery in case of failure.

### Practical examples

- Data normalization: converting input formats to a single standard.

- Enrichment: adding external information (e.g., customer data) to the event.

- Pattern detection: identifying sequences of events that indicate fraud.

- Routing: directing events to different topics based on rules.

# Enrichment

Enrichment is the process of adding additional information to real-time events, making them more complete and useful for analysis or decision-making. In Kafka Streams, this typically means combining data from different sources or enriching messages with extra context.

### Key concepts

- Data enrichment: adding extra attributes to an event to give it more meaning.

- External sources: data can come from other Kafka topics, databases, APIs, or reference systems.

- Objective: transforming raw events into rich, actionable information.

### Enrichment techniques in Kafka Streams

- Joins entre streams

   - Combinar dois fluxos de eventos em tempo real.

   - Exemplo: juntar transações financeiras com dados de geolocalização.

- Joins entre stream e tabela (KTable)

   - Usar uma tabela de referência (ex.: dados de clientes) para enriquecer eventos de um stream.

   - Exemplo: adicionar nome e perfil do cliente a cada transação.

- Lookup em sistemas externos

   - Consultar APIs ou bancos de dados externos durante o processamento.

   - Exemplo: validar dados de cartão de crédito em um serviço antifraude.

- Enriquecimento baseado em contexto

   - Adicionar informações derivadas, como cálculos, classificações ou categorias.

   - Exemplo: calcular risco de transação com base em histórico.

# Aggregation

Aggregation is the process of combining multiple real-time events to produce summarized or derived results. In Kafka Streams, aggregations are fundamental for continuous analyses, such as counts, sums, averages, or more complex calculations.

### Types of aggregations

- Count

   - Counts the number of events per key.

   - Example: counting how many orders were placed per customer.

- Sum / Average

   - Calculates aggregated numerical values.

   - Example: summing the total sales value per region.

- Reduce

   - Combines successive events into a single value.

   - Example: maintaining the last status of an order.

- Aggregate (custom)

   - Allows you to define custom aggregation functions.

   - Example: calculating the risk score of financial transactions.

### Stateful Aggregation

- Unlike stateless transformations (such as map or filter), aggregations are stateful.

- State is maintained locally in RocksDB and replicated in changelogs on Kafka topics.

- This ensures fault tolerance: if one instance fails, another can rebuild the state from the changelogs.

# Joins

Joins are operations that allow you to combine data from different streams or tables (KTables) in real time. They are fundamental for enriching events, correlating information, and generating more complete insights.

### Supported join types

- Stream-Stream Join

   - Combines events from two different streams based on a common key.

   - A time window must be defined to correlate events that arrive at close times.

   - Example: correlate ad clicks (stream A) with completed purchases (stream B).

- Stream-Table Join

   - Combines a stream with a table (KTable) that represents the current state of the data.

   - Example: enriching transactions (stream) with customer data stored in a KTable.

- Table-Table Join

   - Combines two tables (KTables) based on a key.

   - Example: Joining inventory data with pricing data to form a consolidated product view.

### Key features

Stateful processing: Joins maintain local state (via RocksDB) and replicate in changelogs for fault tolerance.

Windowing: In stream joins, it is necessary to define time windows (e.g., 5 minutes) to correlate events arriving at different times.

Delivery semantics: Kafka Streams supports exactly-once processing, ensuring consistency even in failure scenarios.


# Windowed Operations

In Kafka Streams, windowing operations allow you to group and process events at defined time intervals. This is essential for temporal analyses, such as calculating metrics per minute, detecting patterns in second-level windows, or consolidating data into specific periods.

### Key Concepts

Time window: interval used to group related events.

Events with timestamps: Kafka Streams uses the timestamp of events to determine which window they belong to.

Stateful processing: window operations maintain local state (via RocksDB) and replicate in changelogs for fault tolerance.

### Supported Window Types

- Tumbling windows

   - Fixed, non-overlapping windows.

   - Example: counting events every 1 minute.

- Hopping windows

   - Fixed windows that can overlap.

   - Example: calculating average sales in 5-minute windows with a 1-minute jump.

- Sliding windows

   - Movable windows that adjust as events arrive.

   - Example: detecting fraud patterns in consecutive transactions.

- Session windows

   - Dynamic windows based on activity sessions, delimited by periods of inactivity.

   - Example: measuring the duration of a user session on a website.
