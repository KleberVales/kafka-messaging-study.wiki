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




