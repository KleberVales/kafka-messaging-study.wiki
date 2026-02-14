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
KTable | Representa o estado atual de um fluxo de dados, como uma "tabela" de uma base de dados, onde cada chave tem um único valor (o mais recente). | Perfeito para operações que exigem conhecimento do estado atual (ex: junções, agregações).
State Store (Loja de Estado) | Armazenamento local (ex: RocksDB) que permite à aplicação manter e consultar estado. Este estado é tolerante a falhas, sendo replicado num tópico Kafka. | Habilita operações com estado, como agregações e janelas temporais.
Tempo (Time) | Suporte a diferentes conceitos de tempo: event-time (quando o evento ocorreu), processing-time (quando é processado) e ingestion-time (quando chega ao Kafka). | Essencial para processamento baseado em tempo (ex: janelas) com precisão.
Garantias de Processamento (Processing Guarantees) | Oferece semânticas exactly-once (exatamente-uma-vez), garantindo que cada registo é processado uma única vez, mesmo em caso de falhas. | Consistência e fiabilidade dos resultados, essencial para casos de uso críticos.



# Building and deploying secure


# Fault-tolerant Applications for Real-time Filtering


# Transformation



# Enrichment



# Aggregation


# Joins



# Windowed Operations

