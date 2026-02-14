# Kafka Streams

Kafka Streams is a Java library for building real-time stream processing applications on top of Apache Kafka.
You can think of Kafka as the messaging system (the highway that transports the data) and Kafka Streams as the processing application (the vehicles that transform the data along the way).

The table below summarizes the main features and components of Kafka Streams:

Componente/Conceito | Descrição | Benefício/Função
-- | -- | --
Biblioteca Cliente (Client Library) | É uma biblioteca Java/Scala que se integra diretamente na sua aplicação. | Simplicidade de implementação; não requer um cluster de processamento separado.
Topologia de Processamento (Processing Topology) | É um grafo que define a lógica de processamento, composto por processadores (nós) ligados por streams (arestas). | Abstração lógica do fluxo de dados; permite operações complexas.
Processador de Fonte (Source Processor) | Um processador especial que consome dados diretamente de um ou mais tópicos Kafka. | Ponto de entrada dos dados na topologia.
Processador de Sumidouro (Sink Processor) | Um processador especial que envia os dados processados para um tópico Kafka específico. | Ponto de saída dos dados processados.
KStream | Representa um fluxo de registos (records) de dados em movimento, um "rio" de eventos. Cada registo é um par chave-valor imutável. | Ideal para processar cada evento individualmente (ex: filtragem, transformação).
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

