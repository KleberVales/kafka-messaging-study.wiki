# 1. Flink SQL

# 2. Building real-time stream processing applications with SQL

# 3. Including Filtering

# 4. Transforming

# 5. Aggregating

# 6. Joining

# 7. Windowed operations on streaming data

---

||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||

---

# 1. Flink SQL

<p align="justify">Flink SQL is a powerful tool that allows you to process data in real time using the SQL language you already know. Think of it as a bridge connecting the familiar world of relational databases with the dynamic universe of stream processing.<p/>

<p align="justify">If you already work with Kafka Streams, you'll notice that Flink SQL seeks to solve similar problems (stream processing), but through a declarative approach (using SQL) instead of an imperative one (writing code in Java/Scala as in Kafka Streams).<p/>

<p align="justify">Flink SQL is a relational API provided by Apache Flink for processing unlimited (streams) and limited (batches) data. Its key advantage is that it allows you to build complex processing pipelines without writing a single line of Java or Scala code, using only standard SQL queries.<p/>

### How Does it Work?

The operation of Flink SQL can be summarized in four main steps:

- **Define the Sources:** You declare where the data comes from (e.g., a Kafka topic, a CSV file, a database) using the CREATE TABLE command.

- **Define the Sinks:** You declare where the processed data should go (e.g., another Kafka topic, Elasticsearch, JDBC) also with CREATE TABLE.

- **Process with SQL:** You write SQL queries (SELECT, JOIN, GROUP BY) to transform, filter, enrich, or aggregate the data in real time.

- **Execute:** Flink optimizes and executes your SQL as a distributed, fault-tolerant stream processing job.


# 2. Building real-time stream processing applications with SQL

# 3. Including Filtering

Concept: Select only the rows (events) that meet a specific condition, discarding the rest. It is the most basic operation and corresponds to the WHERE clause in SQL.

No Flink SQL:
```sql
-- Criar uma tabela apontando para um tópico Kafka
CREATE TABLE transactions (
    transaction_id STRING,
    user_id STRING,
    amount DECIMAL(10,2),
    currency STRING,
    event_time TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'raw-transactions',
    'format' = 'json'
);

-- Filtrar apenas transações acima de 1000 EUR
CREATE TABLE high_value_transactions AS
SELECT *
FROM transactions
WHERE amount > 1000 AND currency = 'EUR';
```

Features in Flink:

- Filtering is stateless (does not maintain state).

- The result is a new continuous stream with only the events that passed the filter.

- The query is executed in real time: each event is evaluated as soon as it arrives.

# 4. Transforming

Concept: Modify, clean, or enrich each event individually. Includes operations such as SELECT, CAST, string functions, mathematical functions, etc.

No Flink SQL:
```sql
-- Transformar dados: extrair campos, renomear, converter tipos
CREATE TABLE cleaned_transactions AS
SELECT 
    transaction_id,
    UPPER(user_id) AS user_id_upper,           -- String para maiúsculas
    CAST(amount AS DECIMAL(15,2)) AS amount,   -- Garantir precisão
    event_time,
    CASE 
        WHEN amount < 100 THEN 'low'
        WHEN amount < 1000 THEN 'medium'
        ELSE 'high'
    END AS transaction_tier                      -- Novo campo derivado
FROM transactions
WHERE transaction_id IS NOT NULL;                -- Limpeza: remover nulos
```

Features in Flink:

- Stateless (processes event by event).

- Supports all standard SQL functions (UPPER, LOWER, SUBSTRING, CONCAT, mathematical functions, etc.).

- Time functions: YEAR(event_time), HOUR(event_time), etc.

- JSON functions: For semi-structured data, Flink offers JSON_VALUE and JSON_QUERY.

# 5. Aggregating

Concept: Combining multiple events to produce a summary. Because streams are infinite, streaming aggregations require windows (unlike batch aggregation, where everything is aggregated).

No Flink SQL:
```sql
-- Agregação SEM janela (funciona, mas vai acumulando eternamente)
-- Geralmente NÃO é o que queremos em streaming.
CREATE TABLE total_per_user AS
SELECT 
    user_id,
    COUNT(*) AS transaction_count,
    SUM(amount) AS total_amount
FROM transactions
GROUP BY user_id;  -- CUIDADO: Isso é uma "table" que cresce para sempre
```

Agregação com janela (recomendado):

```sql
-- Agregação com Tumbling Window (janela fixa de 1 hora)
CREATE TABLE hourly_stats AS
SELECT 
    user_id,
    TUMBLE_START(event_time, INTERVAL '1' HOUR) AS window_start,
    TUMBLE_END(event_time, INTERVAL '1' HOUR) AS window_end,
    COUNT(*) AS transaction_count,
    SUM(amount) AS total_amount
FROM transactions
GROUP BY 
    user_id,
    TUMBLE(event_time, INTERVAL '1' HOUR);  -- Define a janela
```

Features in Flink:

- **Stateful:** Maintains accumulated values ​​(sums, counts) in an internal state.

- **Fault-tolerant:** The state is periodically checkpointed.

- **Supports:** COUNT, SUM, AVG, MIN, MAX, DISTINCT.

# 6. Joining

Concept: Combining events from two different sources (streams or tables) based on a common key. In the streaming world, joins are more complex because the data arrives over time.

No Flink SQL:

**A. Stream-Stream Join (Interval Join)**

```sql
-- Juntar ordens com pagamentos (devem ocorrer com diferença máxima de 10 minutos)
CREATE TABLE orders_payments AS
SELECT 
    o.order_id,
    o.amount,
    p.payment_method,
    o.order_time,
    p.payment_time
FROM orders o
JOIN payments p
ON o.order_id = p.order_id
AND p.payment_time BETWEEN o.order_time AND o.order_time + INTERVAL '10' MINUTE;
```

**B. Stream-Table Join (Enrichment)**

```sql
-- Enriquecer transações com dados de clientes (tabela de referência)
CREATE TABLE enriched_transactions AS
SELECT 
    t.transaction_id,
    t.amount,
    c.name AS customer_name,
    c.tier AS customer_tier,
    t.event_time
FROM transactions t
JOIN customers c                         -- customers é uma KTable (dados de referência)
ON t.user_id = c.user_id;
```

Features in Flink:

- **Stateful:** Needs to store events on one side of the join until the corresponding event arrives.

- **Types:** Supports INNER JOIN, LEFT JOIN, RIGHT JOIN, FULL OUTER JOIN.

- **Reference tables:** Can be read from Kafka (packed topics) or from databases via CDC.

# 7. Windowed operations on streaming data

Concept: Divide the infinite stream into finite, time-based chunks so that aggregations make sense.

Flink SQL supports 4 window types (very similar to Kafka Streams):

**A. Tumbling Window (Janela Fixa)**

```sql
-- Janelas de 5 minutos, não sobrepostas
SELECT 
    user_id,
    TUMBLE_START(event_time, INTERVAL '5' MINUTE) AS window_start,
    TUMBLE_END(event_time, INTERVAL '5' MINUTE) AS window_end,
    COUNT(*) AS clicks
FROM clicks
GROUP BY 
    user_id,
    TUMBLE(event_time, INTERVAL '5' MINUTE);
```

**B. Hopping Window (Sliding Window)**

```sql
-- Janelas de 15 minutos que avançam a cada 5 minutos (sobrepostas)
SELECT 
    user_id,
    HOP_START(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE) AS window_start,
    HOP_END(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE) AS window_end,
    COUNT(*) AS clicks
FROM clicks
GROUP BY 
    user_id,
    HOP(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE);
```

**C. Session Window (Janela de Sessão)**

```sql
-- Agrupar atividade em sessões (gap de inatividade de 5 minutos)
SELECT 
    user_id,
    SESSION_START(event_time, INTERVAL '5' MINUTE) AS session_start,
    SESSION_END(event_time, INTERVAL '5' MINUTE) AS session_end,
    COUNT(*) AS events_in_session
FROM clicks
GROUP BY 
    user_id,
    SESSION(event_time, INTERVAL '5' MINUTE);
```

**D. Cumulative Window - Specific Flink**

```sql
-- Janelas que acumulam dados: 1 dia, acumulando a cada hora
SELECT 
    user_id,
    CUMULATE_START(event_time, INTERVAL '1' HOUR, INTERVAL '1' DAY) AS window_start,
    CUMULATE_END(event_time, INTERVAL '1' HOUR, INTERVAL '1' DAY) AS window_end,
    COUNT(*) AS daily_running_total
FROM clicks
GROUP BY 
    user_id,
    CUMULATE(event_time, INTERVAL '1' HOUR, INTERVAL '1' DAY);
```

Features of Windows in Flink:

- Watermarks: Flink uses watermarks to handle late events.

- Late Data: You can set WITH (ALLOWED_LATENESS = ...) to accept late data.

- Output: Each window generates a result row when it closes (or when it is updated, in the case of hopping).






