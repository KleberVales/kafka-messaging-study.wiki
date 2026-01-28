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

**- Fault tolerance:** the application's ability to continue operating correctly even when parts of the system fail.

**- Real-time filtering:** the process of selecting, transforming, or discarding real-time events based on defined rules.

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




