# 1. Kafka Streams
# 2. Building and deploying secure
# 3. Fault-tolerant Applications for Real-time Filtering
# 4. Transformation
# 5. Enrichment
# 6. Aggregation
# 7. Joins
# 8. Windowed Operations

---

||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||

---

# 1. Kafka Streams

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


# 2. Building and deploying secure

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


# 3. Fault-tolerant Applications for Real-time Filtering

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


# 4. Transformation

Transformation is one of the most powerful and fundamental concepts in Kafka Streams. If you understand this, you unlock the ability to reshape data in motion.

In the context of Kafka Streams, Transformation is the act of taking one or more input streams, applying a function to change the data, and producing one or more output streams. It is the "T" in ETL (Extract, Transform, Load) applied to real-time data.

Let's break this down by complexity, from simple changes to complex rewrites of the stream.

### 1. The Core Concept: Stateless vs. Stateful Transformation

Every transformation in Kafka Streams falls into one of two categories:

- Stateless Transformation: The processing of a record does not depend on any previous record. Each message is handled in isolation.
    - Example: Changing the format of a field, or filtering out records.

- Stateful Transformation: The processing of a record depends on information from previous records. The application must remember things.
    - Example: Counting the number of clicks per user (you need to remember the previous count to add the new one).

### 2. Common Stateless Transformations (The "Easy" Ones)

These are the daily drivers for most Kafka developers. They are defined in the Kafka Streams DSL (Domain Specific Language).

**A. map / mapValues (Changing the content)**


# 5. Enrichment

Enrichment is one of the most valuable patterns in stream processing. If Transformation is about changing the shape of data, Enrichment is specifically about adding context to data.

In simple terms: Enrichment is the process of taking a raw event and augmenting it with additional relevant information from another source to make it more useful and meaningful.

### The Core Concept

Imagine you are a bank and you receive a raw transaction stream:
{ "user_id": 42, "amount": 500, "merchant_id": "AMZN" }

This event is technically correct, but it's not very useful for a fraud detector or a reporting dashboard. You don't know who the user is, where they live, or what category the merchant is.

**Enrichment** fixes this by joining this raw stream with other datasets:
{ "user_id": 42, "user_name": "John Doe", "user_country": "US", "amount": 500, "merchant_id": "AMZN", "merchant_category": "E-commerce" }

Now, the event is rich with context. This is Enrichment.

### How Enrichment Works in Kafka Streams

In Kafka Streams, enrichment is almost always achieved through a Join operation. You have two main scenarios:

**1. Stream-Table Enrichment (The most common pattern)**

This is the classic "enriching a stream with reference data".

- The Stream: Fast-moving, high-volume events (e.g., clicks, transactions, page views).

- The Table: Slower-changing, contextual data (e.g., user profiles, product catalog, IP geolocation database).

**The Mechanism:**
You store the reference data (the table) in a KTable. This KTable is backed by a state store (RocksDB) inside your application. When a stream event arrives, Kafka Streams instantly looks up the corresponding data in the local state store and combines them.

### 2. Stream-Stream Enrichment

Sometimes you need to enrich one stream with another stream. This is more complex because both sides are constantly moving.

- **Example:** Enriching ad impressions with subsequent user clicks.

- **How it works:** You define a window of time (e.g., "join clicks that happen within 1 hour of an impression"). Kafka Streams stores both sides of the join in state stores for the duration of that window to match them up.


### 3. Lookup Enrichment (External Data)

Sometimes your reference data isn't in Kafka. It might be in a Redis cache, a MySQL database, or a REST API.

The Challenge: You cannot do a synchronous REST call for every event (it would be slow and potentially crash the external system).
The Solution (Pattern):

- Avoid the direct call: Do not call the database in the middle of your stream thread.

- Use a Cache/Loader: Use Kafka Streams' Processor API to periodically load data from the external source into a local state store.

- Enrich locally: Query the local store for enrichment.

Alternatively, you can use Interactive Queries combined with a separate "lookup" service, but the principle remains: never let your stream processing depend on synchronous network calls to external systems.


# 6. Aggregation

Aggregation is the process of taking multiple input records and combining them to produce a single output record based on a specific key and time window. It is the foundation of real-time analytics in Kafka Streams.

If Enrichment is about adding context horizontally (more columns/fields), Aggregation is about summarizing data vertically (reducing many rows into one).

### The Core Concept

Imagine you have a stream of sales transactions:

{ "store_id": "A", "amount": 10 }\
{ "store_id": "A", "amount": 25 }\
{ "store_id": "B", "amount": 15 }

An aggregation would answer questions like:

- "What is the total revenue per store?" → Store A: 35, Store B: 15
- "How many transactions per store?" → Store A: 2, Store B: 1

### The Three Pillars of Aggregation

Every aggregation in Kafka Streams is defined by three things:

- **Grouping:** How do you organize the data? (By store_id, by user_id, etc.)
- **State:** How do you remember the current result? (The running total, the count so far)
- **Time:** When do you consider the aggregation complete? (Tumbling window, hopping window, etc.)

### 1. Grouping: The Foundation

Before you can aggregate, you must group the data. This ensures that all records that belong together (e.g., all transactions for Store A) are processed by the same instance.

```java
// Group a stream of transactions by the store ID
KGroupedStream<String, Transaction> groupedByStore = 
    transactionsStream.groupBy((key, transaction) -> transaction.getStoreId());
```

### 2. Types of Aggregations

Kafka Streams provides three main aggregation operations:

**A. count() - The simplest**

Counts the number of records per key.

Use Case: How many clicks per user?
```java
KTable<String, Long> clickCounts = clicksByUser.count();
```

**B. reduce() - Combine values (same type)**

Combines two values of the same type to produce a new value of the same type.

Use Case: Keep the highest transaction amount per user.
```java
KTable<String, Transaction> highestTransaction = userTransactions.reduce(
    (transaction1, transaction2) -> 
        transaction1.getAmount() > transaction2.getAmount() ? transaction1 : transaction2
);
```

**C. aggregate() - The most flexible**

Combines values and allows the result to be a different type than the input.

Use Case: Calculate running average (needs both sum and count).
```java
// Initialize with an object that holds sum and count
Initializer<Average> averageInitializer = () -> new Average();

// Add each transaction to the running average
Aggregator<String, Transaction, Average> averageAggregator = 
    (key, transaction, average) -> average.add(transaction.getAmount());

KTable<String, Average> averagePerStore = 
    storeTransactions.aggregate(averageInitializer, averageAggregator);
```

### 3. Time Windows: Aggregating Over Time

Without time boundaries, aggregations would grow forever. Windowing allows you to group records that occur within a specific time frame.

**A. Tumbling Windows (Fixed, non-overlapping)**

Think of it as chopping time into equal-sized, non-overlapping segments.

- Example: Total sales per hour.
    - 09:00-10:00: $500
    - 10:00-11:00: $750
    - 11:00-12:00: $600

```java

// Count clicks in 5-minute tumbling windows
KTable<Windowed<String>, Long> clickCounts = 
    clicksByUser
        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
        .count();
```

**B. Hopping Windows (Overlapping)**

Windows that overlap. Useful for smooth, moving metrics.

- Example: 5-minute window that updates every 1 minute.
   - 09:00-09:05: $500
   - 09:01-09:06: $525
   - 09:02-09:07: $550



# 7. Joins

Joins are the mechanism in Kafka Streams that allows you to combine two streams of events—or a stream with a static table—based on a common key. This is how you bring related data together in real time.

If you think of Kafka Streams as a real-time database, Joins are the equivalent of SQL JOIN operations, but applied to continuously flowing data.

### The Core Concept

In a relational database, you join two tables to combine rows. In Kafka Streams, you join two infinite, never-ending streams (or a stream and a table) to combine events as they arrive.

The challenge? Since streams are infinite, the join must happen within a context—usually a time constraint (a window) or against a snapshot of state (a table).

### The Three Types of Joins in Kafka Streams

Kafka Streams provides three primary join patterns, each serving a different purpose.

**1. Stream-Table Join (KStream ⨝ KTable) - Enrichment**

This is the most common and practical join. It's the backbone of Enrichment (which we discussed earlier).

- **The Concept:** You join a fast-moving stream of events against a slowly changing reference dataset (a table). For each event in the stream, Kafka Streams performs a point lookup in the table to fetch the corresponding data.
- **The Mechanism:** The table (KTable) is fully stored in a local RocksDB state store. The join happens locally, synchronously, with no network calls.
- **Output:** A new stream (KStream) where each record is the original event plus the fields from the table.

Example: Enriching clicks with user profiles

```java
KStream<String, Click> clicks = builder.stream("clicks");
KTable<String, UserProfile> users = builder.table("users");

KStream<String, EnrichedClick> enriched = clicks.join(
    users,
    (click, user) -> new EnrichedClick(click, user.getCountry(), user.getAge())
);
```
- Key Requirement: Both streams must have the same key (e.g., user_id).
- Fault Tolerance: The users table is backed by a changelog topic. If the app crashes, the table is rebuilt.

**2. Stream-Stream Join (KStream ⨝ KStream) - Correlation**

This join combines two streams of events. This is inherently time-sensitive because events from one stream might arrive before or after the related event from the other stream.

- **The Concept:** You want to correlate events from two different sources that are related to the same entity (key). For example, join "order placed" events with "payment received" events.
- **The Mechanism:** Because streams are infinite, you must define a window. Kafka Streams stores events from both sides in state stores for the duration of the window. When a new event arrives, it checks the other stream's state store for matching events within the window.
- **Output:** A new stream representing the matched pairs.

Example: Joining orders with payments within 1 hour

```java
KStream<String, Order> orders = builder.stream("orders");
KStream<String, Payment> payments = builder.stream("payments");

// Define a join window of 1 hour
Duration joinWindow = Duration.ofHours(1);

KStream<String, OrderPayment> joined = orders.join(
    payments,
    (order, payment) -> new OrderPayment(order, payment),
    JoinWindows.ofTimeDifferenceAndGrace(joinWindow, Duration.ofMinutes(5)),
    StreamJoined.with(Serdes.String(), orderSerde, paymentSerde)
);
```

- Key Requirement: Both streams share the same key (e.g., order_id).
- State: This is stateful. It stores records from both sides in local RocksDB for the window duration.
- Fault Tolerance: The state stores for both sides are backed by changelog topics.

**3. Table-Table Join (KTable ⨝ KTable) - Materialized View**

This join combines two update streams (changelogs) to create a new, materialized view.

- The Concept: You have two tables (e.g., "current user addresses" and "current user loyalty tier"). You want to create a combined table that always reflects the latest state of both.
- The Mechanism: Kafka Streams maintains local state stores for both tables. When either table is updated, the join is recomputed, and the result is emitted as an update to the resulting KTable.
- Output: A new KTable that represents the current state of the combined data.

Example: Combining user addresses with user loyalty tiers

```java
KTable<String, Address> addresses = builder.table("user-addresses");
KTable<String, LoyaltyTier> tiers = builder.table("user-loyalty");

KTable<String, UserProfile> userProfiles = addresses.join(
    tiers,
    (address, tier) -> new UserProfile(address, tier)
);
```

### Join Types: Inner, Left, and Outer

Just like SQL, Kafka Streams supports different join semantics:

Join Type | KStream-KStream | KStream-KTable | KTable-KTable
-- | -- | -- | --
INNER JOIN | Emits when a matching record is found on both sides within the window. | Emits only if the key exists in the table. | Emits when both sides have a non-null value.
LEFT JOIN | Emits all records from the left stream, with null on the right if no match. | Emits the stream record even if the key doesn't exist in the table (value = null). | Emits when left side is updated, with null if right is null.
OUTER JOIN | Emits when a match is found, or when a window closes with unmatched records from either side. | Not supported. | Emits when either side is updated.


# 8. Windowed Operations

Windowed Operations are the mechanism in Kafka Streams that allow you to subdivide an infinite, never-ending stream of data into finite chunks for processing. Since streams are unbounded, you need a way to define boundaries—windows—to perform meaningful aggregations, joins, or analyses over time.

If Aggregations answer "what is the total?", Windowed Operations answer "what was the total in the last 5 minutes?".

### The Core Concept

Imagine you have a stream of temperature readings from sensors. Without windows, you could calculate the overall average temperature since the beginning of time (which becomes less useful over time). With windows, you can calculate:

- The average temperature every 10 minutes.
- The maximum temperature in the last hour, updated every minute.
- The total rainfall per day.

Windows transform an infinite stream into a series of finite, manageable chunks based on time.

### The Three Dimensions of Windowing

Every window in Kafka Streams is defined by three key characteristics:

- Size: How long is the window? (e.g., 5 minutes, 1 hour, 1 day)
- Advance (or Hop): How often does the window start? (e.g., every minute, every hour)
- Grace Period: How long do you wait for late-arriving data after the window ends?

### Types of Windows in Kafka Streams

Kafka Streams provides four types of windows, each designed for different use cases.

**1. Tumbling Windows (Fixed, Non-Overlapping)**

These are the simplest windows. Time is divided into fixed-size, contiguous, non-overlapping intervals.

- Characteristics:
    - Size = Advance (e.g., a 5-minute window that starts every 5 minutes).
    - Every record belongs to exactly one window.
- Use Case: Daily sales totals, hourly metrics, 5-minute system stats.

Visual Representation:
```text
Time →  09:00   09:05   09:10   09:15
        [======][======][======][======]
Window 1: 09:00-09:05
Window 2: 09:05-09:10
Window 3: 09:10-09:15
```

Code Example:
```java
// Count clicks in 5-minute tumbling windows
KTable<Windowed<String>, Long> clickCounts = 
    clicksByUser
        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
        .count();
```

**2. Hopping Windows (Overlapping)**

These windows have a fixed size, but they "hop" forward by a smaller interval, creating overlap. Records can belong to multiple windows.

- Characteristics:
    - Size > Advance (e.g., a 15-minute window that advances every 5 minutes).
    - Creates smoother, more frequent updates.
- Use Case: Moving averages, real-time dashboards that need frequent updates.

Visual Representation:
```text
Time →  09:00   09:05   09:10   09:15   09:20
Window 1: [========================]
Window 2:         [========================]
Window 3:                 [========================]
```

A record at 09:07 belongs to both Window 1 and Window 2.

Code Example:

```java
// 15-minute windows, updated every 5 minutes
KTable<Windowed<String>, Long> clickCounts = 
    clicksByUser
        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(15))
            .advanceBy(Duration.ofMinutes(5)))
        .count();
```

**3. Sliding Windows (For Stream-Stream Joins)**

This is a special type of window used exclusively for joining two streams. It defines the maximum time difference between two events that should be considered a match.

- Characteristics:
    - Not used for aggregations like count() or aggregate().
    - Used only in KStream-KStream joins.
    - Defines a "before-and-after" boundary around each event.
- Use Case: Joining an order event with a payment event that occurred within +/- 5 minutes.

Visual Representation:

For an event at time T, the sliding window includes events from other streams that occur between T - 5 minutes and T + 5 minutes.

Code Example:
```text
// Join orders and payments that occur within 10 minutes of each other
Duration windowSize = Duration.ofMinutes(10);
Duration gracePeriod = Duration.ofMinutes(5);

KStream<String, OrderPayment> joined = orders.join(
    payments,
    (order, payment) -> new OrderPayment(order, payment),
    JoinWindows.ofTimeDifferenceAndGrace(windowSize, gracePeriod),
    StreamJoined.with(Serdes.String(), orderSerde, paymentSerde)
);
```

**4. Session Windows (Dynamically Sized)**

Unlike the previous windows which are based on fixed time intervals, Session Windows are based on periods of activity followed by inactivity. They capture a burst of events from the same key.

- Characteristics:
    - No fixed size. Windows start with the first event and end after a period of inactivity (the "session gap").
    - Different keys have different window boundaries based on their own activity patterns.
- Use Case: User sessions on a website, IoT device activity periods, phone call durations.

Visual Representation:

For a specific user:
```text
Events:  09:00   09:02   09:05               09:30   09:32
         [=======Session 1=======]          [==Session 2==]
         Gap > 5 minutes                    Gap > 5 minutes
```

























