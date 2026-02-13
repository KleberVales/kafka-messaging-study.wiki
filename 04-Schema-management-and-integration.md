# What is Schema management and integration?

Schema management refers to the process of maintaining and controlling the structure of a database schema over time. A schema defines how data is organized—tables, columns, relationships, constraints, indexes, and procedures. As applications evolve, schemas must adapt without compromising data integrity or system performance.

### Key aspects:

- Tracking changes: Monitoring modifications to tables, constraints, and indexes to avoid inconsistencies.

- Version control: Ensuring schema updates are documented and reversible.

- Synchronization: Keeping development, testing, and production environments aligned.

- Minimizing downtime: Applying schema changes carefully to prevent disruptions or data loss.

### Schema Integration
Schema integration is the process of combining multiple database schemas into a single, unified schema. This is common in data warehousing, enterprise systems, or when merging applications.

Steps involved:

- Schema transformation – Converting schemas into a common representation.

- Schema matching – Identifying correspondences between entities (e.g., "Customer" in one schema vs. "Client" in another).

- Conflict resolution – Handling naming conflicts, structural differences, or semantic mismatches.

- Schema merging – Creating a global schema that supports consistent access and management of data.

### Why It Matters

- **Data consistency:** Prevents duplication and ensures uniform access.

- **Scalability:** Supports integration of new systems or applications.

- **Collaboration:** Enables multiple teams to work on shared data models.

- **Decision-making:** Facilitates unified reporting and analytics across diverse data sources.

# Using Schema Registry

The Schema Registry is an essential component for managing and validating schemas in Kafka-based systems. It acts as a centralized repository that ensures producers and consumers share data in a consistent, secure, and evolving manner.

### Main functions

- Armazenamento centralizado de schemas

   - Mantém todos os schemas usados por tópicos Kafka em um único lugar.

   - Evita inconsistências entre diferentes aplicações.

- Validação automática

   - Garante que mensagens publicadas estejam em conformidade com o schema registrado.

   - Evita que dados inválidos ou incompatíveis sejam enviados.

- Compatibilidade de versões

   - Suporta políticas de evolução de schema (backward, forward, full).

   - Permite que sistemas antigos e novos coexistam sem quebra de integração.

### Integration with Producers and Consumers

- Producer

   - Serializes messages using formats such as Avro, Protobuf, or JSON Schema.

   - Registers the schema in the Schema Registry and sends the identifier along with the message.

- Consumer

   - Query the Schema Registry to obtain the correct schema.

   - Deserializes the message according to the registered version.

# Managing Schema Evolution

Schema evolution is an unavoidable challenge in distributed systems: data changes over time, new fields are added, some are removed or modified. In Kafka, managing schema evolution means enabling producers and consumers to continue functioning even as message formats evolve.

### Key concepts

**- Schema Evolution:** The process of updating data definitions without breaking version compatibility.

**- Compatibility:** Ensures that old and new messages can be read correctly.

**- Schema Registry:** A component that centralizes and validates schema evolution, applying compatibility rules.

### Types of compatibility supported by the Schema Registry

- Backward compatibility

   - Consumidores antigos conseguem ler mensagens produzidas com o novo schema.

   - Exemplo: adicionar um novo campo com valor default.

- Forward compatibility

  - Consumidores novos conseguem ler mensagens antigas.

  - Exemplo: remover um campo que não é mais usado.

- Full compatibility

  - Garante tanto backward quanto forward.

  - Ideal para sistemas críticos que precisam de máxima estabilidade.

- None

   - Sem garantias de compatibilidade.

   - Usado em cenários experimentais ou de prototipagem.

# Integrating with external systems via Kafka Connect

Kafka Connect is a framework that facilitates integration between Apache Kafka and external systems (databases, storage systems, APIs, data warehouses). It allows you to move data into and out of Kafka in a scalable and reliable way, without the need to write complex custom code.

### Key concepts

- Connectors:

   - Source connectors → capturam dados de sistemas externos e publicam em tópicos Kafka.
Exemplo: ler registros de um banco de dados relacional e enviar para Kafka.

   - Sink connectors → consomem dados de tópicos Kafka e gravam em sistemas externos.
Exemplo: enviar eventos do Kafka para um data lake ou Elasticsearch.

- Workers:

   - Processos que executam os connectors.

   - Podem rodar em modo standalone (para testes) ou distributed (para produção).

- Tasks:

   - Unidades de execução de um connector.

   - Permitem paralelismo e escalabilidade.

### Integration with Schema Registry

Kafka Connect can use the Schema Registry to ensure that data transferred between external systems and Kafka follows a consistent schema.

This avoids incompatibility issues when different applications consume the same data.

Example: a source connector that reads data from a MySQL database can serialize the records in Avro and register the schema in the Schema Registry, ensuring that downstream consumers understand the data correctly.




