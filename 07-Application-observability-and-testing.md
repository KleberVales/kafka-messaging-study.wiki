# Application Observability

Observability means being able to understand the internal state of your system by looking at: Logs, Metrics and Traces.

In Kafka-based systems, observability is essential because: Communication is asynchronous, Failures may not be immediate, Consumers may lag and Events may be delayed or retried.

### Logging

### Metrics

### Tracing

# Application Testing (Kafka)

Testing Kafka applications is more complex because: Messaging is asynchronous, Ordering matters, Timing issues exist and Offsets must be handled correctly.

### Unit Testing

### Integration Testing

### Contract Testing

### End-to-End Testing

# Monitoring from a Developer Perspective 

<p align="justify">Monitoring, from a developer's perspective, is not just about tracking infrastructure metrics (CPU, memory, network), but about ensuring that the application's behavior is aligned with business requirements and that problems can be detected and resolved quickly.<p/>

### Key points of attention

**Application observability**

- Collection of structured logs and tracing to understand execution flows.
- Performance metrics (latency, throughput, errors) directly linked to the code.
- Use of tools such as OpenTelemetry to standardize data collection.

**User-oriented monitoring**

- Focus on metrics that reflect the customer experience (response time, service availability).
- Alerts configured to detect degradations before they impact the end user.

**Integration with the development cycle**

- Continuous monitoring from test environments to production.
- Rapid feedback for developers to fix bugs or bottlenecks.
- Automated alerts and dashboards integrated into the CI/CD workflow.

**DevOps Culture**

- Developers actively participate in defining metrics and alerts.
- Monitoring is not the sole responsibility of the operations team; it is shared.
- Tools such as Prometheus, Grafana, Datadog, or Elastic Stack are common in this context.

**Benefits**

- Early problem detection: bugs and logic flaws can be identified in real time.
- Continuous improvement: metrics help guide code and architecture optimizations.
- Increased reliability: applications become more resilient and predictable.
- End-to-end visibility: from code to user experience.

# Validating Performance

<p align="justify">Performance validation is the process of verifying whether a system, application, or employee actually delivers the expected results according to previously defined requirements. It goes beyond measuring metrics: it's about confirming whether the observed performance is valid, reliable, and aligned with business or technical objectives.<p/>

**Perspectiva Organizacional**

- Recursos Humanos: usada para avaliar colaboradores, identificando pontos fortes, necessidades de treinamento e oportunidades de crescimento.
- Institucional: aplicada em órgãos públicos ou empresas para validar se metas e indicadores de desempenho estão sendo atingidos de forma consistente.

**Technical Perspective (Software and Systems Development)**

- Load and stress testing: validating whether the application supports the expected volume of users and transactions.
- Benchmarking: comparing performance with market standards or previous versions.
- Key metrics: latency, throughput, resource consumption, error rate.
- Continuous validation: integration with CI/CD pipelines to ensure that each new version maintains or improves performance.

**Common Steps**

- Defining criteria – establishing acceptable metrics and limits.
- Data collection – monitoring logs, metrics, and user feedback.
- Comparative analysis – verifying if the results meet the requirements.
- Adjustments and optimization – correcting bottlenecks or identified flaws.
- Revalidation – repeating the process to confirm improvements.

**Benefits**

- Reliability: ensures that the system or employee is capable of delivering what is expected.
- Efficiency: avoids wasting resources and time.
- Quality: ensures that performance does not compromise the user experience or the organization's objectives.
- Continuous improvement: creates a data-driven improvement culture.

