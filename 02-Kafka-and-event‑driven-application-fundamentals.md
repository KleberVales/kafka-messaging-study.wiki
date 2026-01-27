# topics

Topics are categories or names of data streams where messages are stored and published. They are the fundamental unit of data organization in Kafka.

### Characteristics of the Topics:

1. Unique Identifier: Each topic has a unique name in the Kafka cluster, used to produce and consume messages.

2. Immutability of Messages: Once written, messages in a topic cannot be changed (they are append-only).

3. Partitioning:

   - A topic is divided into partitions to allow for parallelism and scalability.

   - Each partition is an ordered and immutable sequence of messages.

   - Messages within a partition have a unique offset (incremental ID).

4. Replication:

   - Partitions are replicated across multiple brokers (Kafka servers) for fault tolerance.

   - One replica is the leader (receives and handles requests), the others are safeguards.


